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

package cacher

import (
	"context"
	"fmt"
	"os"
	"runtime/metrics"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
	"sigs.k8s.io/yaml"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	etcd3testing "k8s.io/apiserver/pkg/storage/etcd3/testing"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/utils/clock"
)

// BenchmarkCacherInit measures Cacher construction + Ready against an etcd
// pre-seeded with corev1.Pod copies of testdata/exemplar_pod.yaml. It runs
// once with RangeStream off and once on to compare initial-sync paths.
func BenchmarkCacherInit(b *testing.B) {
	const namespaces = 1
	const podsPerNS = 150_000
	const total = namespaces * podsPerNS

	// SizeBasedListCostEstimate registers a singleton on the etcd3 store
	// per-init, conflicting on reuse. Reusing the store speeds up the
	// bench. Unsure how to fully solve this.
	featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.SizeBasedListCostEstimate, false)

	ctx := context.Background()

	server, etcdStorage := newCorev1EtcdTestStorage(b)
	b.Cleanup(func() { server.Terminate(b) })

	seedCorev1PodsParallel(b, ctx, etcdStorage, namespaces, podsPerNS, 64)

	modes := []struct {
		name        string
		rangeStream bool
	}{
		{name: "Paginated", rangeStream: false},
		{name: "RangeStream", rangeStream: true},
	}

	// Warm every code path exactly once before the timed loop, so the first
	// measured sample in each mode doesn't pay cold bbolt mmap, JIT/icache,
	// or mode-specific lazy init. Done outside b.Run so `-count=N` doesn't
	// re-warm N times and accumulate GC pressure from the discarded heap.
	for _, m := range modes {
		warmupCacherInit(b, ctx, etcdStorage, m.rangeStream,
			"/pods/", schema.GroupResource{Resource: "pods"},
			func() runtime.Object { return &corev1.Pod{} },
			func() runtime.Object { return &corev1.PodList{} },
			getCorev1PodAttrs)
	}

	for _, m := range modes {
		b.Run(fmt.Sprintf("Mode=%s", m.name), func(b *testing.B) {
			featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.RangeStream, m.rangeStream)

			b.ResetTimer()
			b.ReportAllocs()
			var cpuSeconds float64
			for i := 0; i < b.N; i++ {
				config := Config{
					Storage:             etcdStorage,
					Versioner:           storage.APIObjectVersioner{},
					GroupResource:       schema.GroupResource{Resource: "pods"},
					EventsHistoryWindow: DefaultEventFreshDuration,
					ResourcePrefix:      "/pods/",
					KeyFunc: func(obj runtime.Object) (string, error) {
						return storage.NamespaceKeyFunc("/pods/", obj)
					},
					GetAttrsFunc: getCorev1PodAttrs,
					NewFunc:      func() runtime.Object { return &corev1.Pod{} },
					NewListFunc:  func() runtime.Object { return &corev1.PodList{} },
					Codec:        corev1ProtoCodec,
					Clock:        clock.RealClock{},
				}
				cpuBefore := readProcessCPUSeconds()
				cacher, err := NewCacherFromConfig(config)
				if err != nil {
					b.Fatal(err)
				}
				if err := cacher.Wait(ctx); err != nil {
					b.Fatal(err)
				}
				cpuSeconds += readProcessCPUSeconds() - cpuBefore
				b.StopTimer()
				cacher.Stop()
				b.StartTimer()
			}
			b.ReportMetric(cpuSeconds/float64(b.N), "cpu-s/op")
			b.ReportMetric(float64(total), "pods/cache")
		})
	}
}

// BenchmarkCacherInitSecrets measures Cacher construction + Ready against an
// etcd pre-seeded with ~1 MiB corev1.Secret objects. Models a Helm-heavy
// cluster where cacher init has to chew through ~1 GB of opaque payload on
// cold sync. Same mode matrix as BenchmarkCacherInit so the per-mode deltas
// are directly comparable across resource shapes.
func BenchmarkCacherInitSecrets(b *testing.B) {
	const namespaces = 1
	const secretsPerNS = 2_000
	const total = namespaces * secretsPerNS
	const payloadBytes = 512 << 10 // 512 KiB per Secret; total ≈ 1 GiB

	featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.SizeBasedListCostEstimate, false)

	ctx := context.Background()

	server, etcdStorage := newCorev1SecretEtcdTestStorage(b)
	b.Cleanup(func() { server.Terminate(b) })

	seedCorev1SecretsParallel(b, ctx, etcdStorage, namespaces, secretsPerNS, payloadBytes, 32)

	// Warm up both sync code paths so the first measured sample in each mode
	// isn't penalized for cold bbolt pages, JIT/icache state, and any
	// first-execution lazy init in the Paginated vs RangeStream branches.
	for _, warm := range []bool{false, true} {
		warmupCacherInit(b, ctx, etcdStorage, warm, "/secrets/", schema.GroupResource{Resource: "secrets"},
			func() runtime.Object { return &corev1.Secret{} },
			func() runtime.Object { return &corev1.SecretList{} },
			getCorev1SecretAttrs)
	}

	modes := []struct {
		name        string
		rangeStream bool
	}{
		{name: "Paginated", rangeStream: false},
		{name: "RangeStream", rangeStream: true},
	}
	for _, m := range modes {
		b.Run(fmt.Sprintf("Mode=%s", m.name), func(b *testing.B) {
			featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.RangeStream, m.rangeStream)

			b.ResetTimer()
			b.ReportAllocs()
			var cpuSeconds float64
			for i := 0; i < b.N; i++ {
				config := Config{
					Storage:             etcdStorage,
					Versioner:           storage.APIObjectVersioner{},
					GroupResource:       schema.GroupResource{Resource: "secrets"},
					EventsHistoryWindow: DefaultEventFreshDuration,
					ResourcePrefix:      "/secrets/",
					KeyFunc: func(obj runtime.Object) (string, error) {
						return storage.NamespaceKeyFunc("/secrets/", obj)
					},
					GetAttrsFunc: getCorev1SecretAttrs,
					NewFunc:      func() runtime.Object { return &corev1.Secret{} },
					NewListFunc:  func() runtime.Object { return &corev1.SecretList{} },
					Codec:        corev1ProtoCodec,
					Clock:        clock.RealClock{},
				}
				cpuBefore := readProcessCPUSeconds()
				cacher, err := NewCacherFromConfig(config)
				if err != nil {
					b.Fatal(err)
				}
				if err := cacher.Wait(ctx); err != nil {
					b.Fatal(err)
				}
				cpuSeconds += readProcessCPUSeconds() - cpuBefore
				b.StopTimer()
				cacher.Stop()
				b.StartTimer()
			}
			b.ReportMetric(cpuSeconds/float64(b.N), "cpu-s/op")
			b.ReportMetric(float64(total), "secrets/cache")
			b.ReportMetric(float64(payloadBytes), "bytes/secret")
		})
	}
}

// warmupCacherInit runs a single Cacher init + Wait and discards the cacher,
// to page in bbolt's mmap region and warm any one-shot caches before the
// timed b.Run loop starts. The caller invokes once per mode (rangeStream
// on/off) so both sync code paths are hot before measurement.
func warmupCacherInit(b *testing.B, ctx context.Context, etcdStorage storage.Interface, rangeStream bool, prefix string, gr schema.GroupResource, newFn, newListFn func() runtime.Object, getAttrs storage.AttrFunc) {
	b.Helper()
	featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.RangeStream, rangeStream)
	config := Config{
		Storage:             etcdStorage,
		Versioner:           storage.APIObjectVersioner{},
		GroupResource:       gr,
		EventsHistoryWindow: DefaultEventFreshDuration,
		ResourcePrefix:      prefix,
		KeyFunc: func(obj runtime.Object) (string, error) {
			return storage.NamespaceKeyFunc(prefix, obj)
		},
		GetAttrsFunc: getAttrs,
		NewFunc:      newFn,
		NewListFunc:  newListFn,
		Codec:        corev1ProtoCodec,
		Clock:        clock.RealClock{},
	}
	cacher, err := NewCacherFromConfig(config)
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	if err := cacher.Wait(ctx); err != nil {
		b.Fatalf("warmup wait: %v", err)
	}
	cacher.Stop()
}

func newLargeSecret(payloadBytes int) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "helm-release-",
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"payload": make([]byte, payloadBytes),
		},
	}
}

func seedCorev1SecretsParallel(b *testing.B, ctx context.Context, etcdStorage storage.Interface, namespaces, secretsPerNS, payloadBytes, workers int) {
	b.Helper()

	g, gctx := errgroup.WithContext(ctx)
	jobs := make(chan *corev1.Secret, workers*4)

	for range workers {
		g.Go(func() error {
			var out corev1.Secret
			for s := range jobs {
				key := fmt.Sprintf("/secrets/%s/%s", s.Namespace, s.Name)
				if err := etcdStorage.Create(gctx, key, s, &out, 0); err != nil {
					return err
				}
			}
			return nil
		})
	}

	g.Go(func() error {
		defer close(jobs)
		for range namespaces {
			ns := utilrand.String(10)
			for range secretsPerNS {
				s := newLargeSecret(payloadBytes)
				s.Namespace = ns
				s.Name = s.GenerateName + utilrand.String(10)
				s.UID = uuid.NewUUID()
				select {
				case jobs <- s:
				case <-gctx.Done():
					return gctx.Err()
				}
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		b.Fatalf("seed: %v", err)
	}
}

// BenchmarkEtcdRangeFetch isolates the wire+server portion of watch cache
// initialization. It mirrors what watchChan.sync() does:
//   - RangeStream=false: paginated KV.Get calls with WithLimit, looping until
//     !More (the same loop as watcher.sync at watcher.go:324-359).
//   - RangeStream=true: a single KV.GetStream over the full prefix, drained to
//     a GetResponse (mirroring syncStream in watcher.go:362+).
//
// Decode is excluded — only mvccpb.KeyValue allocs and gRPC framing are timed.
func BenchmarkEtcdRangeFetch(b *testing.B) {
	const podsPerNS = 1_000
	const pageLimit = 500 // matches defaultWatcherMaxLimit in watcher.go
	featuregatetesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.SizeBasedListCostEstimate, false)

	ctx := context.Background()
	server, etcdStorage := newCorev1EtcdTestStorage(b)
	b.Cleanup(func() { server.Terminate(b) })
	seedCorev1PodsParallel(b, ctx, etcdStorage, 1, podsPerNS, 64)
	_ = etcdStorage

	// The etcd3 store prepends etcd3testing.PathPrefix() (default /registry) to
	// every key, so direct etcd reads must use the prefixed path.
	keyPrefix := etcd3testing.AddPrefix("/pods/")
	if keyPrefix[len(keyPrefix)-1] != '/' {
		keyPrefix += "/"
	}
	rangeEnd := clientv3.GetPrefixRangeEnd(keyPrefix)
	client := server.V3Client.Client

	b.Run(fmt.Sprintf("Pods=%d/Mode=Paginated", podsPerNS), func(b *testing.B) {
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			opts := []clientv3.OpOption{
				clientv3.WithLimit(pageLimit),
				clientv3.WithRange(rangeEnd),
			}
			preparedKey := keyPrefix
			var withRev int64
			total := 0
			for {
				resp, err := client.KV.Get(ctx, preparedKey, opts...)
				if err != nil {
					b.Fatal(err)
				}
				total += len(resp.Kvs)
				if !resp.More {
					break
				}
				lastKey := resp.Kvs[len(resp.Kvs)-1].Key
				preparedKey = string(lastKey) + "\x00"
				if withRev == 0 {
					withRev = resp.Header.Revision
					opts = append(opts, clientv3.WithRev(withRev))
				}
			}
			if total != podsPerNS {
				b.Fatalf("got %d kvs, want %d", total, podsPerNS)
			}
		}
		b.ReportMetric(float64(podsPerNS), "kvs/op")
	})

	b.Run(fmt.Sprintf("Pods=%d/Mode=RangeStream", podsPerNS), func(b *testing.B) {
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			// Mirror watcher.syncStream (watcher.go:365): iterate the stream
			// chan directly, count KVs per chunk, free per-slot after consume.
			streamResp, err := client.KV.GetStream(ctx, keyPrefix, clientv3.WithRange(rangeEnd))
			if err != nil {
				b.Fatal(err)
			}
			total := 0
			for r := range streamResp {
				if err := r.Err(); err != nil {
					b.Fatal(err)
				}
				rangeResp := r.RangeResponse
				for k, kv := range rangeResp.Kvs {
					_ = kv
					total++
					rangeResp.Kvs[k] = nil
				}
			}
			if total != podsPerNS {
				b.Fatalf("got %d kvs, want %d", total, podsPerNS)
			}
		}
		b.ReportMetric(float64(podsPerNS), "kvs/op")
	})
}

// BenchmarkEtcdRangeFetchExternal is the same wire-only measurement as
// BenchmarkEtcdRangeFetch, but against an already-populated external etcd
// (no seeding). Configure with:
//
//	RANGESTREAM_ETCD_ENDPOINT=localhost:2379
//	RANGESTREAM_ETCD_PREFIX=/registry-bench/shape-ns50-pods150000   (or similar)
//
// The prefix should be the etcd directory that contains a /pods/ subtree —
// e.g. populated by TestPopulateEtcdForBenchmark in the integration suite.
// Reports kvs/op so the metric is comparable to BenchmarkEtcdRangeFetch.
func BenchmarkEtcdRangeFetchExternal(b *testing.B) {
	const pageLimit = 500 // matches defaultWatcherMaxLimit in watcher.go

	endpoint := os.Getenv("RANGESTREAM_ETCD_ENDPOINT")
	if endpoint == "" {
		b.Skip("Set RANGESTREAM_ETCD_ENDPOINT to run external wire bench")
	}
	basePrefix := os.Getenv("RANGESTREAM_ETCD_PREFIX")
	if basePrefix == "" {
		b.Fatal("RANGESTREAM_ETCD_PREFIX must point at the populated etcd subtree (e.g. /registry-bench/shape-ns50-pods150000)")
	}

	ctx := context.Background()
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}})
	if err != nil {
		b.Fatalf("clientv3.New: %v", err)
	}
	b.Cleanup(func() { _ = cli.Close() })

	keyPrefix := basePrefix
	if keyPrefix[len(keyPrefix)-1] != '/' {
		keyPrefix += "/"
	}
	keyPrefix += "pods/"
	rangeEnd := clientv3.GetPrefixRangeEnd(keyPrefix)

	// Probe the corpus size once so each iteration can sanity-check it got everything.
	probe, err := cli.KV.Get(ctx, keyPrefix, clientv3.WithRange(rangeEnd), clientv3.WithCountOnly())
	if err != nil {
		b.Fatalf("probe count: %v", err)
	}
	totalKVs := int(probe.Count)
	if totalKVs == 0 {
		b.Fatalf("no keys under %q — wrong RANGESTREAM_ETCD_PREFIX?", keyPrefix)
	}
	b.Logf("external corpus: %d keys under %s", totalKVs, keyPrefix)

	b.Run(fmt.Sprintf("Pods=%d/Mode=Paginated", totalKVs), func(b *testing.B) {
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			opts := []clientv3.OpOption{
				clientv3.WithLimit(pageLimit),
				clientv3.WithRange(rangeEnd),
			}
			preparedKey := keyPrefix
			var withRev int64
			total := 0
			for {
				resp, err := cli.KV.Get(ctx, preparedKey, opts...)
				if err != nil {
					b.Fatal(err)
				}
				total += len(resp.Kvs)
				if !resp.More {
					break
				}
				lastKey := resp.Kvs[len(resp.Kvs)-1].Key
				preparedKey = string(lastKey) + "\x00"
				if withRev == 0 {
					withRev = resp.Header.Revision
					opts = append(opts, clientv3.WithRev(withRev))
				}
			}
			if total != totalKVs {
				b.Fatalf("got %d kvs, want %d", total, totalKVs)
			}
		}
		b.ReportMetric(float64(totalKVs), "kvs/op")
	})

	b.Run(fmt.Sprintf("Pods=%d/Mode=RangeStream", totalKVs), func(b *testing.B) {
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			streamResp, err := cli.KV.GetStream(ctx, keyPrefix, clientv3.WithRange(rangeEnd))
			if err != nil {
				b.Fatal(err)
			}
			total := 0
			for r := range streamResp {
				if err := r.Err(); err != nil {
					b.Fatal(err)
				}
				rangeResp := r.RangeResponse
				for k, kv := range rangeResp.Kvs {
					_ = kv
					total++
					rangeResp.Kvs[k] = nil
				}
			}
			if total != totalKVs {
				b.Fatalf("got %d kvs, want %d", total, totalKVs)
			}
		}
		b.ReportMetric(float64(totalKVs), "kvs/op")
	})
}

// readProcessCPUSeconds returns non-idle CPU time used by the Go process
// (user + GC + scavenger), in seconds since process start. We deliberately
// subtract /cpu/classes/idle because /cpu/classes/total is GOMAXPROCS *
// wall-time and would report ~GOMAXPROCS cpu-s per wall second even at
// 0% utilization.
func readProcessCPUSeconds() float64 {
	samples := [2]metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/idle:cpu-seconds"},
	}
	metrics.Read(samples[:])
	return samples[0].Value.Float64() - samples[1].Value.Float64()
}

func loadExemplarPod(b *testing.B) *corev1.Pod {
	b.Helper()
	const path = "testdata/exemplar_pod.yaml"
	data, err := os.ReadFile(path)
	if err != nil {
		b.Fatalf("read %q: %v", path, err)
	}
	var pod corev1.Pod
	if err := yaml.Unmarshal(data, &pod); err != nil {
		b.Fatalf("decode %q: %v", path, err)
	}
	return &pod
}

func randomizeCorev1Pod(pod *corev1.Pod, ns string) {
	pod.Namespace = ns
	pod.Name = pod.GenerateName + utilrand.String(10)
	pod.UID = uuid.NewUUID()
	pod.ResourceVersion = ""
	pod.Spec.NodeName = "some-node-prefix-" + utilrand.String(6)
}

func seedCorev1PodsParallel(b *testing.B, ctx context.Context, etcdStorage storage.Interface, namespaces, podsPerNS, workers int) {
	b.Helper()

	exemplar := loadExemplarPod(b)
	g, gctx := errgroup.WithContext(ctx)
	jobs := make(chan *corev1.Pod, workers*4)

	for range workers {
		g.Go(func() error {
			var out corev1.Pod
			for pod := range jobs {
				key := fmt.Sprintf("/pods/%s/%s", pod.Namespace, pod.Name)
				if err := etcdStorage.Create(gctx, key, pod, &out, 0); err != nil {
					return err
				}
			}
			return nil
		})
	}

	g.Go(func() error {
		defer close(jobs)
		for range namespaces {
			ns := utilrand.String(10)
			for range podsPerNS {
				p := exemplar.DeepCopy()
				randomizeCorev1Pod(p, ns)
				select {
				case jobs <- p:
				case <-gctx.Done():
					return gctx.Err()
				}
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		b.Fatalf("seed: %v", err)
	}
}
