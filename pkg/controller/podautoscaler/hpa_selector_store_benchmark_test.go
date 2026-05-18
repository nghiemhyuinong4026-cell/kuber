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

package podautoscaler

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/kubernetes/pkg/controller/util/selectors"
)

// Realistic scale parameters:
// - Large clusters: 10,000+ HPAs, 100+ pods per HPA, spread across 10-100 namespaces
// - Hot namespaces: some namespaces have disproportionately more HPAs (platform namespaces)

type benchConfig struct {
	name       string
	totalHPAs  int
	podsPerHPA int
	namespaces int
	// unique label sets per HPA's pod group (usually 1 for same ReplicaSet)
	uniqueLabelSets int
	concurrency     int
}

func defaultConfigs() []benchConfig {
	return []benchConfig{
		{
			name:            "10kHPAs_100pods_10ns_50workers",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      10,
			uniqueLabelSets: 1,
			concurrency:     50,
		},
		{
			name:            "10kHPAs_100pods_10ns_100workers",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      10,
			uniqueLabelSets: 1,
			concurrency:     100,
		},
		{
			name:            "10kHPAs_100pods_10ns_200workers",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      10,
			uniqueLabelSets: 1,
			concurrency:     200,
		},
		{
			name:            "10kHPAs_100pods_100ns_100workers",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      100,
			uniqueLabelSets: 1,
			concurrency:     100,
		},
		{
			name:            "10kHPAs_100pods_10ns_100workers_5labels",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      10,
			uniqueLabelSets: 5,
			concurrency:     100,
		},
		{
			name:            "1kHPAs_500pods_5ns_100workers",
			totalHPAs:       1000,
			podsPerHPA:      500,
			namespaces:      5,
			uniqueLabelSets: 1,
			concurrency:     100,
		},
	}
}

// generateTestData creates HPAs and pod lists for benchmarking.
// HPAs are distributed evenly across namespaces.
// Each HPA has a unique selector like "app=hpa-<i>".
// Pods are generated with labels matching their owning HPA.
func generateTestData(cfg benchConfig) (hpas []hpaTestData, podsByHPA [][]*v1.Pod) {
	hpasPerNS := cfg.totalHPAs / cfg.namespaces
	hpas = make([]hpaTestData, 0, cfg.totalHPAs)
	podsByHPA = make([][]*v1.Pod, 0, cfg.totalHPAs)

	for ns := 0; ns < cfg.namespaces; ns++ {
		namespace := fmt.Sprintf("ns-%d", ns)
		for h := range hpasPerNS {
			hpaIdx := ns*hpasPerNS + h
			hpaName := fmt.Sprintf("hpa-%d", hpaIdx)
			selectorStr := fmt.Sprintf("app=hpa-%d", hpaIdx)
			sel, _ := labels.Parse(selectorStr)

			hpas = append(hpas, hpaTestData{
				key:       selectors.Key{Name: hpaName, Namespace: namespace},
				namespace: namespace,
				selector:  sel,
			})

			pods := make([]*v1.Pod, 0, cfg.podsPerHPA)
			for p := 0; p < cfg.podsPerHPA; p++ {
				labelSet := map[string]string{
					"app": fmt.Sprintf("hpa-%d", hpaIdx),
				}
				// Add variation in label sets if configured
				if cfg.uniqueLabelSets > 1 {
					variant := p % cfg.uniqueLabelSets
					labelSet["variant"] = fmt.Sprintf("v%d", variant)
				}
				pods = append(pods, &v1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("pod-%d-%d", hpaIdx, p),
						Namespace: namespace,
						Labels:    labelSet,
					},
				})
			}
			podsByHPA = append(podsByHPA, pods)
		}
	}
	return hpas, podsByHPA
}

type hpaTestData struct {
	key       selectors.Key
	namespace string
	selector  labels.Selector
}

// BenchmarkOldBiMultimap benchmarks the original BiMultimap-based approach
// with global mutex and temporary pod insertion/deletion.
func BenchmarkOldBiMultimap(b *testing.B) {
	for _, cfg := range defaultConfigs() {
		b.Run(cfg.name, func(b *testing.B) {
			benchmarkOldApproach(b, cfg)
		})
	}
}

// BenchmarkNewSelectorStore benchmarks the new hpaSelectorStore approach
// with per-namespace read-only matching.
func BenchmarkNewSelectorStore(b *testing.B) {
	for _, cfg := range defaultConfigs() {
		b.Run(cfg.name, func(b *testing.B) {
			benchmarkNewApproach(b, cfg)
		})
	}
}

func benchmarkOldApproach(b *testing.B, cfg benchConfig) {
	hpas, podsByHPA := generateTestData(cfg)

	// Setup: register all HPAs in BiMultimap
	bimap := selectors.NewBiMultimap()
	var mu sync.Mutex

	for _, hpa := range hpas {
		bimap.PutSelector(hpa.key, hpa.selector)
	}

	b.ResetTimer()
	b.ReportAllocs()

	// Simulate concurrent reconciliation
	var ops atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()

	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < b.N; i++ {
				hpaIdx := (workerID + i*cfg.concurrency) % len(hpas)
				pods := podsByHPA[hpaIdx]

				// This is what the old code does: lock, insert pods, reverse select, cleanup
				mu.Lock()
				hpaSet := map[selectors.Key]struct{}{}
				for _, p := range pods {
					podKey := selectors.Key{Name: p.Name, Namespace: p.Namespace}
					bimap.Put(podKey, p.Labels)
					selectingHpas, ok := bimap.ReverseSelect(podKey)
					if ok {
						for _, hpa := range selectingHpas {
							hpaSet[hpa] = struct{}{}
						}
					}
				}
				bimap.KeepOnly([]selectors.Key{})
				mu.Unlock()

				ops.Add(1)
			}
		}(w)
	}
	wg.Wait()

	elapsed := time.Since(start)
	totalOps := ops.Load()
	b.ReportMetric(float64(totalOps)/elapsed.Seconds(), "ops/s")
	b.ReportMetric(float64(elapsed.Milliseconds())/float64(totalOps), "ms/op")
}

func benchmarkNewApproach(b *testing.B, cfg benchConfig) {
	hpas, podsByHPA := generateTestData(cfg)

	// Setup: register all HPAs in the new store
	store := newHPASelectorStore()
	for _, hpa := range hpas {
		store.Put(hpa.namespace, hpa.key, hpa.selector)
	}

	b.ResetTimer()
	b.ReportAllocs()

	// Simulate concurrent reconciliation
	var ops atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()

	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < b.N; i++ {
				hpaIdx := (workerID + i*cfg.concurrency) % len(hpas)
				pods := podsByHPA[hpaIdx]
				namespace := hpas[hpaIdx].namespace

				_ = store.HPAsMatchingPods(namespace, pods, 0)

				ops.Add(1)
			}
		}(w)
	}
	wg.Wait()

	elapsed := time.Since(start)
	totalOps := ops.Load()
	b.ReportMetric(float64(totalOps)/elapsed.Seconds(), "ops/s")
	b.ReportMetric(float64(elapsed.Milliseconds())/float64(totalOps), "ms/op")
}

// BenchmarkMemoryFootprint reports the memory usage of both approaches.
func BenchmarkMemoryFootprint(b *testing.B) {
	for _, cfg := range []benchConfig{
		{
			name:            "10kHPAs_10ns",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      10,
			uniqueLabelSets: 1,
			concurrency:     100,
		},
		{
			name:            "10kHPAs_100ns",
			totalHPAs:       10000,
			podsPerHPA:      100,
			namespaces:      100,
			uniqueLabelSets: 1,
			concurrency:     100,
		},
	} {
		b.Run("Old_"+cfg.name, func(b *testing.B) {
			benchmarkOldMemory(b, cfg)
		})
		b.Run("New_"+cfg.name, func(b *testing.B) {
			benchmarkNewMemory(b, cfg)
		})
	}
}

func benchmarkOldMemory(b *testing.B, cfg benchConfig) {
	hpas, _ := generateTestData(cfg)

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	bimap := selectors.NewBiMultimap()
	for _, hpa := range hpas {
		bimap.PutSelector(hpa.key, hpa.selector)
	}

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	var allocBytes int64
	if memAfter.TotalAlloc >= memBefore.TotalAlloc {
		allocBytes = int64(memAfter.TotalAlloc - memBefore.TotalAlloc)
	}
	b.ReportMetric(float64(allocBytes), "total_alloc_bytes")
	b.ReportMetric(float64(allocBytes)/float64(cfg.totalHPAs), "bytes/hpa")
	b.ReportMetric(float64(memAfter.HeapInuse), "heap_inuse_bytes")
}

func benchmarkNewMemory(b *testing.B, cfg benchConfig) {
	hpas, _ := generateTestData(cfg)

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	store := newHPASelectorStore()
	for _, hpa := range hpas {
		store.Put(hpa.namespace, hpa.key, hpa.selector)
	}

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	var allocBytes int64
	if memAfter.TotalAlloc >= memBefore.TotalAlloc {
		allocBytes = int64(memAfter.TotalAlloc - memBefore.TotalAlloc)
	}
	b.ReportMetric(float64(allocBytes), "total_alloc_bytes")
	b.ReportMetric(float64(allocBytes)/float64(cfg.totalHPAs), "bytes/hpa")
	b.ReportMetric(float64(memAfter.HeapInuse), "heap_inuse_bytes")
}

// BenchmarkThroughputComparison directly compares throughput at different
// concurrency levels by measuring total operations completed in a fixed time window.
func BenchmarkThroughputComparison(b *testing.B) {
	cfg := benchConfig{
		totalHPAs:       10000,
		podsPerHPA:      100,
		namespaces:      10,
		uniqueLabelSets: 1,
	}
	hpas, podsByHPA := generateTestData(cfg)

	for _, concurrency := range []int{50, 100, 200} {
		b.Run(fmt.Sprintf("Old_concurrency_%d", concurrency), func(b *testing.B) {
			bimap := selectors.NewBiMultimap()
			var mu sync.Mutex
			for _, hpa := range hpas {
				bimap.PutSelector(hpa.key, hpa.selector)
			}

			b.ResetTimer()
			b.ReportAllocs()

			var wg sync.WaitGroup
			for w := range concurrency {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for i := 0; i < b.N; i++ {
						hpaIdx := (workerID + i*concurrency) % len(hpas)
						pods := podsByHPA[hpaIdx]

						mu.Lock()
						hpaSet := map[selectors.Key]struct{}{}
						for _, p := range pods {
							podKey := selectors.Key{Name: p.Name, Namespace: p.Namespace}
							bimap.Put(podKey, p.Labels)
							selectingHpas, ok := bimap.ReverseSelect(podKey)
							if ok {
								for _, hpa := range selectingHpas {
									hpaSet[hpa] = struct{}{}
								}
							}
						}
						bimap.KeepOnly([]selectors.Key{})
						mu.Unlock()
					}
				}(w)
			}
			wg.Wait()
		})

		b.Run(fmt.Sprintf("New_concurrency_%d", concurrency), func(b *testing.B) {
			store := newHPASelectorStore()
			for _, hpa := range hpas {
				store.Put(hpa.namespace, hpa.key, hpa.selector)
			}

			b.ResetTimer()
			b.ReportAllocs()

			var wg sync.WaitGroup
			for w := range concurrency {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for i := 0; i < b.N; i++ {
						hpaIdx := (workerID + i*concurrency) % len(hpas)
						pods := podsByHPA[hpaIdx]
						namespace := hpas[hpaIdx].namespace

						_ = store.HPAsMatchingPods(namespace, pods, 0)
					}
				}(w)
			}
			wg.Wait()
		})
	}
}

// BenchmarkContention measures mutex contention time directly.
func BenchmarkContention(b *testing.B) {
	cfg := benchConfig{
		totalHPAs:       10000,
		podsPerHPA:      100,
		namespaces:      10,
		uniqueLabelSets: 1,
		concurrency:     100,
	}
	hpas, podsByHPA := generateTestData(cfg)

	b.Run("Old_contention", func(b *testing.B) {
		bimap := selectors.NewBiMultimap()
		var mu sync.Mutex
		for _, hpa := range hpas {
			bimap.PutSelector(hpa.key, hpa.selector)
		}

		var totalWait atomic.Int64

		b.ResetTimer()
		var wg sync.WaitGroup
		for w := 0; w < cfg.concurrency; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < b.N; i++ {
					hpaIdx := (workerID + i*cfg.concurrency) % len(hpas)
					pods := podsByHPA[hpaIdx]

					waitStart := time.Now()
					mu.Lock()
					totalWait.Add(time.Since(waitStart).Nanoseconds())

					hpaSet := map[selectors.Key]struct{}{}
					for _, p := range pods {
						podKey := selectors.Key{Name: p.Name, Namespace: p.Namespace}
						bimap.Put(podKey, p.Labels)
						selectingHpas, ok := bimap.ReverseSelect(podKey)
						if ok {
							for _, hpa := range selectingHpas {
								hpaSet[hpa] = struct{}{}
							}
						}
					}
					bimap.KeepOnly([]selectors.Key{})
					mu.Unlock()
				}
			}(w)
		}
		wg.Wait()

		avgWaitNs := totalWait.Load() / int64(b.N*cfg.concurrency)
		b.ReportMetric(float64(avgWaitNs)/1e6, "avg_wait_ms")
	})

	b.Run("New_contention", func(b *testing.B) {
		store := newHPASelectorStore()
		for _, hpa := range hpas {
			store.Put(hpa.namespace, hpa.key, hpa.selector)
		}

		var totalWait atomic.Int64

		b.ResetTimer()
		var wg sync.WaitGroup
		for w := 0; w < cfg.concurrency; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < b.N; i++ {
					hpaIdx := (workerID + i*cfg.concurrency) % len(hpas)
					pods := podsByHPA[hpaIdx]
					namespace := hpas[hpaIdx].namespace

					waitStart := time.Now()
					_ = store.HPAsMatchingPods(namespace, pods, 0)
					totalWait.Add(time.Since(waitStart).Nanoseconds())
				}
			}(w)
		}
		wg.Wait()

		avgWaitNs := totalWait.Load() / int64(b.N*cfg.concurrency)
		b.ReportMetric(float64(avgWaitNs)/1e6, "avg_wait_ms")
	})
}
