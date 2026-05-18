//go:build !windows

/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package apiserver

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"sigs.k8s.io/yaml"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/features"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	clientset "k8s.io/client-go/kubernetes"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/cmd/kube-apiserver/app/options"
	"k8s.io/kubernetes/test/integration/framework"
	"k8s.io/kubernetes/test/utils/ktesting"
)

const loadBenchWorkerCount = 50

// exemplarPodRelPath points at the same YAML the unit bench
// (BenchmarkCacherInit) seeds into etcd, so integration and unit benchmarks
// exercise an identical realistic pod shape.
const exemplarPodRelPath = "../../../staging/src/k8s.io/apiserver/pkg/storage/cacher/testdata/exemplar_pod.yaml"

// loadExemplarPodTemplate reads the shared exemplar pod and strips
// server-managed fields so it can be sent through Pods().Create.
func loadExemplarPodTemplate(tb testing.TB) *v1.Pod {
	tb.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		tb.Fatal("runtime.Caller failed")
	}
	p := filepath.Join(filepath.Dir(thisFile), exemplarPodRelPath)
	data, err := os.ReadFile(p)
	if err != nil {
		tb.Fatalf("read %q: %v", p, err)
	}
	var pod v1.Pod
	if err := yaml.Unmarshal(data, &pod); err != nil {
		tb.Fatalf("decode %q: %v", p, err)
	}
	pod.ResourceVersion = ""
	pod.UID = ""
	pod.Generation = 0
	pod.CreationTimestamp = metav1.Time{}
	pod.ManagedFields = nil
	pod.Spec.NodeName = ""
	pod.Status = v1.PodStatus{}
	return &pod
}

// benchShape mirrors the dims slice in BenchmarkCacherInit
// (staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_init_bench_test.go).
// Each integration benchmark and populate run is parameterised by these
// SIG-scalability dimensions so unit and integration results are comparable.
type benchShape struct {
	namespaces int
	podsPerNS  int
}

func (s benchShape) totalPods() int { return s.namespaces * s.podsPerNS }

// dirName is the etcd subdirectory under the user-supplied base prefix where
// this shape's data lives. Stable so populate is idempotent across runs.
func (s benchShape) dirName() string {
	return fmt.Sprintf("shape-ns%d-pods%d", s.namespaces, s.totalPods())
}

// subBenchName matches the b.Run name used by BenchmarkCacherInit so benchstat
// output for the unit and integration benchmarks lines up.
func (s benchShape) subBenchName() string {
	return fmt.Sprintf("Namespaces=%d/Pods=%d", s.namespaces, s.totalPods())
}

var benchShapes = []benchShape{
	{namespaces: 10_000, podsPerNS: 15}, // 150k pods, many small namespaces
	{namespaces: 50, podsPerNS: 3_000},  // 150k pods, few large namespaces
	{namespaces: 100, podsPerNS: 1_100}, // 110k pods, medium
	{namespaces: 1, podsPerNS: 150_000}, // 150k pods in a single namespace; matches BenchmarkCacherInit
}

func getLoadBenchConfig() (endpoint, basePrefix string, ok bool) {
	endpoint = os.Getenv("RANGESTREAM_ETCD_ENDPOINT")
	if endpoint == "" {
		return "", "", false
	}
	basePrefix = os.Getenv("RANGESTREAM_ETCD_PREFIX")
	if basePrefix == "" {
		basePrefix = "/registry"
	}
	return endpoint, basePrefix, true
}

// TestPopulateEtcdForBenchmark creates pods in an external etcd for use by
// BenchmarkWatchCacheInitializationLarge. Run this once before running the benchmark:
//
//	RANGESTREAM_ETCD_ENDPOINT=localhost:2379 go test -run TestPopulateEtcdForBenchmark \
//	  ./test/integration/apiserver -v -timeout=120m
//
// Each shape (10000x15, 50x3000, 100x1100) is populated under a distinct etcd
// subdirectory so the benchmark can target one shape at a time. Re-running is
// idempotent: already-existing namespaces and pods are skipped. To populate or
// re-populate a single shape, use -run with the shape's subtest name, e.g.
// -run "TestPopulateEtcdForBenchmark/Namespaces=50".
func TestPopulateEtcdForBenchmark(t *testing.T) {
	etcdEndpoint, basePrefix, ok := getLoadBenchConfig()
	if !ok {
		t.Skip("Set RANGESTREAM_ETCD_ENDPOINT to populate benchmark data")
	}

	for shapeIdx, shape := range benchShapes {
		t.Run(shape.subBenchName(), func(t *testing.T) {
			populateShape(t, etcdEndpoint, path.Join(basePrefix, shape.dirName()), shapeIdx, shape)
		})
	}
}

// populateShape stands up a temporary apiserver pointing at the shape's etcd
// subdirectory, then creates the shape's namespaces and pods through the API.
// Going through the API (rather than writing to etcd directly) ensures the
// data on disk matches what kube-apiserver would write, including admission
// plugins, defaulting, and storage encoding.
func populateShape(t *testing.T, etcdEndpoint, prefix string, shapeIdx int, shape benchShape) {
	tCtx := ktesting.Init(t)
	_, restConfig, tearDown := framework.StartTestServer(tCtx, t, framework.TestServerSetup{
		ModifyServerRunOptions: func(opts *options.ServerRunOptions) {
			opts.Etcd.StorageConfig.Transport.ServerList = []string{etcdEndpoint}
			opts.Etcd.StorageConfig.Prefix = prefix
			// StartTestServer doesn't run kube-controller-manager, so the
			// default ServiceAccount is never created in user namespaces and
			// the ServiceAccount admission plugin rejects every pod create.
			opts.Admission.GenericAdmission.DisablePlugins = append(opts.Admission.GenericAdmission.DisablePlugins, "ServiceAccount")
		},
	})
	defer tearDown()

	// Build a high-QPS client; the default 5/10 throttles 50 workers to ~5 ops/sec.
	highQPSConfig := *restConfig
	highQPSConfig.QPS = 500
	highQPSConfig.Burst = 1000
	clientSet, err := clientset.NewForConfig(&highQPSConfig)
	if err != nil {
		t.Fatalf("Failed to build high-QPS client: %v", err)
	}

	nsNames := make([]string, shape.namespaces)
	for i := range shape.namespaces {
		nsNames[i] = fmt.Sprintf("bs%d-ns%07d", shapeIdx, i)
	}

	t.Logf("Creating %d namespaces (prefix %s)...", shape.namespaces, prefix)
	nsStart := time.Now()
	createNamespacesParallel(t, clientSet, nsNames)
	t.Logf("Created %d namespaces in %.1fs", shape.namespaces, time.Since(nsStart).Seconds())

	total := shape.totalPods()
	t.Logf("Creating %d pods (%d per namespace)...", total, shape.podsPerNS)
	podStart := time.Now()
	createPodsParallel(t, clientSet, nsNames, shape.podsPerNS)
	t.Logf("Done: %d pods in %.1fs. Shape %s ready under %s.",
		total, time.Since(podStart).Seconds(), shape.subBenchName(), prefix)
}

func createNamespacesParallel(t *testing.T, clientSet clientset.Interface, names []string) {
	var created atomic.Int64
	jobs := make(chan string, loadBenchWorkerCount*4)
	var wg sync.WaitGroup
	start := time.Now()
	for range loadBenchWorkerCount {
		wg.Go(func() {
			for name := range jobs {
				ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
				if _, err := clientSet.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
					if !apierrors.IsAlreadyExists(err) {
						t.Logf("Warning: failed to create namespace %s: %v", name, err)
					}
				}
				n := created.Add(1)
				if n%1000 == 0 {
					t.Logf("  %d/%d namespaces created (%.1fs elapsed)", n, len(names), time.Since(start).Seconds())
				}
			}
		})
	}
	for _, name := range names {
		jobs <- name
	}
	close(jobs)
	wg.Wait()
}

func createPodsParallel(t *testing.T, clientSet clientset.Interface, nsNames []string, podsPerNS int) {
	type podJob struct {
		ns, name string
		index    int
	}
	exemplar := loadExemplarPodTemplate(t)
	total := len(nsNames) * podsPerNS
	var created atomic.Int64
	jobs := make(chan podJob, loadBenchWorkerCount*4)
	var wg sync.WaitGroup
	start := time.Now()
	for range loadBenchWorkerCount {
		wg.Go(func() {
			for j := range jobs {
				pod := makeBenchPod(exemplar, j.ns, j.name, j.index)
				if _, err := clientSet.CoreV1().Pods(j.ns).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
					if !apierrors.IsAlreadyExists(err) {
						t.Logf("Warning: failed to create pod %s/%s: %v", j.ns, j.name, err)
					}
				}
				n := created.Add(1)
				if n%5000 == 0 {
					t.Logf("  %d/%d pods created (%.1fs elapsed)", n, total, time.Since(start).Seconds())
				}
			}
		})
	}
	for nsIdx, ns := range nsNames {
		for j := range podsPerNS {
			jobs <- podJob{ns: ns, name: fmt.Sprintf("pod-%07d", j), index: nsIdx*podsPerNS + j}
		}
	}
	close(jobs)
	wg.Wait()
}

// makeBenchPod deep-copies the exemplar pod and stamps it with this job's
// namespace, name, and index. The exemplar already carries a realistic shape
// (labels, annotations, multi-container spec, ~5 KB serialized), so we don't
// need to inflate it with synthetic padding.
func makeBenchPod(exemplar *v1.Pod, ns, name string, globalIdx int) *v1.Pod {
	pod := exemplar.DeepCopy()
	pod.Namespace = ns
	pod.Name = name
	pod.GenerateName = ""
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels["app"] = "rangestream-benchmark"
	pod.Labels["index"] = strconv.Itoa(globalIdx)
	return pod
}

// BenchmarkWatchCacheInitializationLarge measures watch cache initialization
// latency, peak heap, and CPU usage at scale against a real external etcd.
// It runs the same SIG-scalability shapes as BenchmarkCacherInit so the
// integration and unit benchmarks can be compared directly.
//
// Prerequisites:
//  1. Start an external etcd: etcd --data-dir=/tmp/etcd-bench &
//  2. Populate data (run once): RANGESTREAM_ETCD_ENDPOINT=localhost:2379 go test -run TestPopulateEtcdForBenchmark ...
//  3. Run benchmark: RANGESTREAM_ETCD_ENDPOINT=localhost:2379 go test -bench BenchmarkWatchCacheInitializationLarge ...
//
// Use -bench with a regex to limit to one shape, e.g.
// -bench "BenchmarkWatchCacheInitializationLarge/Namespaces=50".
//
// Reported metrics: s/init, peak-MB, cpu-s/init, allocs/op, B/op
func BenchmarkWatchCacheInitializationLarge(b *testing.B) {
	etcdEndpoint, basePrefix, ok := getLoadBenchConfig()
	if !ok {
		b.Skip("Set RANGESTREAM_ETCD_ENDPOINT to run large benchmark")
	}

	for _, shape := range benchShapes {
		b.Run(shape.subBenchName(), func(b *testing.B) {
			shapePrefix := path.Join(basePrefix, shape.dirName())
			for _, rangeStream := range []bool{false, true} {
				b.Run(fmt.Sprintf("RangeStream=%v", rangeStream), func(b *testing.B) {
					runLoadBenchmark(b, etcdEndpoint, shapePrefix, shape.totalPods(), rangeStream)
				})
			}
		})
	}
}

func runLoadBenchmark(b *testing.B, etcdEndpoint, prefix string, objectCount int, rangeStreamEnabled bool) {
	b.ReportAllocs()
	featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.RangeStream, rangeStreamEnabled)

	var prevCount int
	var prevSum float64

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tCtx := ktesting.Init(b)

		var before, after syscall.Rusage
		syscall.Getrusage(syscall.RUSAGE_SELF, &before) //nolint:errcheck
		ht := startHeapTracker()

		b.StartTimer()

		clientSet, _, tearDownFn := framework.StartTestServer(tCtx, b, framework.TestServerSetup{
			ModifyServerRunOptions: func(opts *options.ServerRunOptions) {
				opts.Etcd.StorageConfig.Transport.ServerList = []string{etcdEndpoint}
				opts.Etcd.StorageConfig.Prefix = prefix
				opts.Etcd.EnableWatchCache = true
				opts.Etcd.WatchCacheSizes = []string{fmt.Sprintf("pods#%d", objectCount+1000)}
			},
		})

		b.StopTimer()

		syscall.Getrusage(syscall.RUSAGE_SELF, &after) //nolint:errcheck
		close(ht.stop)
		peakHeap := <-ht.peak

		preciseDuration, newCount, newSum, err := getWatchCacheInitDuration(tCtx, clientSet, "pods", prevCount, prevSum)
		if err != nil {
			b.Errorf("Failed to get watch cache init duration: %v", err)
		}
		initsDelta := float64(newCount - prevCount)
		sumDelta := newSum - prevSum
		prevCount = newCount
		prevSum = newSum

		userNs := after.Utime.Nano() - before.Utime.Nano()
		sysNs := after.Stime.Nano() - before.Stime.Nano()
		cpuSec := float64(userNs+sysNs) / float64(time.Second)

		b.ReportMetric(preciseDuration, "s/init")
		b.ReportMetric(initsDelta, "inits/op")
		b.ReportMetric(sumDelta, "sum-s/init")
		b.ReportMetric(float64(peakHeap)/1024/1024, "peak-MB")
		b.ReportMetric(cpuSec, "cpu-s/init")

		tearDownFn()
	}
}

type heapTracker struct {
	stop chan struct{}
	peak chan uint64
}

// startHeapTracker samples runtime.MemStats.HeapInuse every 100ms and returns
// the peak value observed between start and close(ht.stop).
func startHeapTracker() *heapTracker {
	ht := &heapTracker{stop: make(chan struct{}), peak: make(chan uint64, 1)}
	go func() {
		var peak uint64
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if m.HeapInuse > peak {
				peak = m.HeapInuse
			}
			select {
			case <-ht.stop:
				ht.peak <- peak
				return
			case <-ticker.C:
			}
		}
	}()
	return ht
}
