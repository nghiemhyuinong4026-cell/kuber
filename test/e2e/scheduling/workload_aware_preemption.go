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

package scheduling

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/e2e/framework"
	e2enode "k8s.io/kubernetes/test/e2e/framework/node"
	e2epod "k8s.io/kubernetes/test/e2e/framework/pod"
	admissionapi "k8s.io/pod-security-admission/api"
)

const extendedResourceName = "example.com/combined-resource"

var _ = SIGDescribe("WorkloadAwarePreemption", framework.WithFeatureGate(features.WorkloadAwarePreemption), func() {
	f := framework.NewDefaultFramework("workload-aware-preemption")
	f.NamespacePodSecurityLevel = admissionapi.LevelPrivileged

	createPodGroup := func(ctx context.Context, pg *schedulingv1alpha3.PodGroup) {
		cs := f.ClientSet
		ns := f.Namespace.Name
		_, err := cs.SchedulingV1alpha3().PodGroups(ns).Create(ctx, pg, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create PodGroup %s", pg.Name)
	}

	deletePodGroup := func(ctx context.Context, name string) {
		cs := f.ClientSet
		ns := f.Namespace.Name
		ginkgo.By("Deleting PodGroup")
		err := cs.SchedulingV1alpha3().PodGroups(ns).Delete(ctx, name, metav1.DeleteOptions{})
		framework.ExpectNoError(err, "failed to delete PodGroup")
	}

	createPriorityClass := func(ctx context.Context, pc *schedulingv1.PriorityClass) {
		cs := f.ClientSet
		_, err := cs.SchedulingV1().PriorityClasses().Create(ctx, pc, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create priority class %s", pc.Name)
	}

	deletePriorityClass := func(ctx context.Context, name string) {
		cs := f.ClientSet
		err := cs.SchedulingV1().PriorityClasses().Delete(ctx, name, metav1.DeleteOptions{})
		framework.ExpectNoError(err, "failed to delete priority class: %s", name)
	}

	addExtendedResource := func(ctx context.Context, nodeName string) {
		cs := f.ClientSet
		resName := v1.ResourceName(extendedResourceName)
		ginkgo.By("Adding extended resource to node")
		e2enode.AddExtendedResource(ctx, cs, nodeName, resName, resource.MustParse("2"))
	}

	removeExtendedResource := func(ctx context.Context, nodeName string) {
		cs := f.ClientSet
		resName := v1.ResourceName(extendedResourceName)
		ginkgo.By("Removing extended resource from node")
		e2enode.RemoveExtendedResource(ctx, cs, nodeName, resName)
	}

	makePod := func(nodeName string, name, pgName string, priority string) *v1.Pod {
		ns := f.Namespace.Name
		p := e2epod.MakePod(ns, map[string]string{"kubernetes.io/hostname": nodeName}, nil, admissionapi.LevelPrivileged, "")
		p.ObjectMeta.GenerateName = name + "-"
		p.Spec.PriorityClassName = priority
		if pgName != "" {
			p.Spec.SchedulingGroup = &v1.PodSchedulingGroup{PodGroupName: &pgName}
		}
		p.Spec.Containers[0].Resources.Requests = v1.ResourceList{v1.ResourceName(extendedResourceName): resource.MustParse("1")}
		p.Spec.Containers[0].Resources.Limits = v1.ResourceList{v1.ResourceName(extendedResourceName): resource.MustParse("1")}
		return p
	}

	getNodeName := func(ctx context.Context) string {
		cs := f.ClientSet
		ginkgo.By("Listing nodes and picking one")
		nodes, err := cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		framework.ExpectNoError(err, "failed to list nodes")
		if len(nodes.Items) == 0 {
			ginkgo.Fail("no nodes found in cluster")
		}
		return nodes.Items[0].Name
	}

	isPodPreempted := func(ctx context.Context, podName string) bool {
		cs := f.ClientSet
		ns := f.Namespace.Name
		pod, err := cs.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true
			}
			framework.ExpectNoError(err, "failed to get pod %s", podName)
		}
		return pod.Status.Phase == v1.PodFailed || pod.Status.Phase == v1.PodPending
	}

	verifyPodRunningOnNode := func(ctx context.Context, podName, nodeName string) {
		cs := f.ClientSet
		ns := f.Namespace.Name
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, podName, ns), "pod %s failed to run", podName)
		pod, err := cs.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		framework.ExpectNoError(err, "failed to get pod %s", podName)
		gomega.Expect(pod.Spec.NodeName).To(gomega.Equal(nodeName))
	}

	f.It("should preempt entire group with All disruption mode", func(ctx context.Context) {
		cs := f.ClientSet
		ns := f.Namespace.Name

		ginkgo.By("Creating PriorityClasses")
		lowPriorityName := "low-priority-" + ns
		highPriorityName := "high-priority-" + ns
		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: lowPriorityName},
			Value:      100,
		})
		defer deletePriorityClass(ctx, lowPriorityName)
		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: highPriorityName},
			Value:      1000,
		})
		defer deletePriorityClass(ctx, highPriorityName)

		nodeName := getNodeName(ctx)
		addExtendedResource(ctx, nodeName)
		defer removeExtendedResource(ctx, nodeName)

		ginkgo.By("Creating PG-all (Gang, All disruption)")
		pgAllName := "pg-all-" + ns
		pgAll := &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: pgAllName, Namespace: ns},
			Spec: schedulingv1alpha3.PodGroupSpec{
				PriorityClassName: lowPriorityName,
				SchedulingPolicy: schedulingv1alpha3.PodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.GangSchedulingPolicy{MinCount: 2},
				},
				DisruptionMode: &schedulingv1alpha3.DisruptionMode{All: &schedulingv1alpha3.AllDisruptionMode{}},
			},
		}
		createPodGroup(ctx, pgAll)
		defer deletePodGroup(ctx, pgAll.Name)

		ginkgo.By("Creating pods for PG-all")
		all1 := makePod(nodeName, "all1", pgAllName, lowPriorityName)
		all1, err := cs.CoreV1().Pods(ns).Create(ctx, all1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod all1")

		all2 := makePod(nodeName, "all2", pgAllName, lowPriorityName)
		all2, err = cs.CoreV1().Pods(ns).Create(ctx, all2, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod all2")

		ginkgo.By("Verifying all low priority pods are running")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, all1.Name, ns), "pod all1 failed to run")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, all2.Name, ns), "pod all2 failed to run")

		ginkgo.By("Creating PG-preemptor (Gang, High priority, needs 1 unit)")
		pgPreemptorName := "pg-preemptor-" + ns
		pgPreemptor := &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: pgPreemptorName, Namespace: ns},
			Spec: schedulingv1alpha3.PodGroupSpec{
				PriorityClassName: highPriorityName,
				SchedulingPolicy: schedulingv1alpha3.PodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.GangSchedulingPolicy{MinCount: 1},
				},
			},
		}
		createPodGroup(ctx, pgPreemptor)
		defer deletePodGroup(ctx, pgPreemptor.Name)

		ginkgo.By("Creating pods for PG-preemptor")
		hp1 := makePod(nodeName, "hp1", pgPreemptorName, highPriorityName)
		hp1, err = cs.CoreV1().Pods(ns).Create(ctx, hp1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod hp1")

		ginkgo.By("Verifying high priority pods are running")
		verifyPodRunningOnNode(ctx, hp1.Name, nodeName)

		ginkgo.By("Verifying all pods in PG-all are preempted")
		gomega.Expect(isPodPreempted(ctx, all1.Name)).To(gomega.BeTrueBecause("pod %s should be preempted", all1.Name))
		gomega.Expect(isPodPreempted(ctx, all2.Name)).To(gomega.BeTrueBecause("pod %s should be preempted", all2.Name))
	})

	f.It("should preempt partial group with Single disruption mode", func(ctx context.Context) {
		cs := f.ClientSet
		ns := f.Namespace.Name

		ginkgo.By("Creating PriorityClasses")
		lowPriorityName := "low-priority-" + ns
		highPriorityName := "high-priority-" + ns

		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: lowPriorityName},
			Value:      100,
		})
		defer deletePriorityClass(ctx, lowPriorityName)
		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: highPriorityName},
			Value:      1000,
		})
		defer deletePriorityClass(ctx, highPriorityName)

		nodeName := getNodeName(ctx)

		addExtendedResource(ctx, nodeName)
		defer removeExtendedResource(ctx, nodeName)

		ginkgo.By("Creating PG-single (Basic, Single disruption)")
		pgSingleName := "pg-single-" + ns
		pgSingle := &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: pgSingleName, Namespace: ns},
			Spec: schedulingv1alpha3.PodGroupSpec{
				PriorityClassName: lowPriorityName,
				SchedulingPolicy: schedulingv1alpha3.PodGroupSchedulingPolicy{
					Basic: &schedulingv1alpha3.BasicSchedulingPolicy{},
				},
				DisruptionMode: &schedulingv1alpha3.DisruptionMode{Single: &schedulingv1alpha3.SingleDisruptionMode{}},
			},
		}
		createPodGroup(ctx, pgSingle)
		defer deletePodGroup(ctx, pgSingle.Name)

		ginkgo.By("Creating pods for PG-single")

		single1 := makePod(nodeName, "single1", pgSingleName, lowPriorityName)
		single1, err := cs.CoreV1().Pods(ns).Create(ctx, single1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod single1")

		single2 := makePod(nodeName, "single2", pgSingleName, lowPriorityName)
		single2, err = cs.CoreV1().Pods(ns).Create(ctx, single2, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod single2")

		ginkgo.By("Verifying all low priority pods are running")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, single1.Name, ns), "pod single1 failed to run")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, single2.Name, ns), "pod single2 failed to run")

		ginkgo.By("Creating PG-preemptor (Gang, High priority, needs 1 unit)")
		pgPreemptorName := "pg-preemptor-" + ns
		pgPreemptor := &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: pgPreemptorName, Namespace: ns},
			Spec: schedulingv1alpha3.PodGroupSpec{
				PriorityClassName: highPriorityName,
				SchedulingPolicy: schedulingv1alpha3.PodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.GangSchedulingPolicy{MinCount: 1},
				},
			},
		}
		createPodGroup(ctx, pgPreemptor)
		defer deletePodGroup(ctx, pgPreemptor.Name)

		ginkgo.By("Creating pods for PG-preemptor")
		hp1 := makePod(nodeName, "hp1", pgPreemptorName, highPriorityName)
		hp1, err = cs.CoreV1().Pods(ns).Create(ctx, hp1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod hp1")

		ginkgo.By("Verifying high priority pods are running")
		verifyPodRunningOnNode(ctx, hp1.Name, nodeName)

		ginkgo.By("Verifying at least one pod in PG-single is preempted and one remains running")

		p1Preempted := isPodPreempted(ctx, single1.Name)
		p2Preempted := isPodPreempted(ctx, single2.Name)

		if !p1Preempted && !p2Preempted {
			ginkgo.Fail("expected at least one pod from PG-single to be preempted")
		}
		if p1Preempted && p2Preempted {
			ginkgo.Fail("expected at least one pod from PG-single to remain running")
		}
	})

	f.It("should preempt partial group with Single disruption mode by an individual pod", func(ctx context.Context) {
		cs := f.ClientSet
		ns := f.Namespace.Name

		ginkgo.By("Creating PriorityClasses")
		lowPriorityName := "low-priority-" + ns
		highPriorityName := "high-priority-" + ns

		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: lowPriorityName},
			Value:      100,
		})
		defer deletePriorityClass(ctx, lowPriorityName)
		createPriorityClass(ctx, &schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: highPriorityName},
			Value:      1000,
		})
		defer deletePriorityClass(ctx, highPriorityName)

		nodeName := getNodeName(ctx)

		addExtendedResource(ctx, nodeName)
		defer removeExtendedResource(ctx, nodeName)

		ginkgo.By("Creating PG-single (Basic, Single disruption)")
		pgSingleName := "pg-single-" + ns
		pgSingle := &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: pgSingleName, Namespace: ns},
			Spec: schedulingv1alpha3.PodGroupSpec{
				PriorityClassName: lowPriorityName,
				SchedulingPolicy: schedulingv1alpha3.PodGroupSchedulingPolicy{
					Basic: &schedulingv1alpha3.BasicSchedulingPolicy{},
				},
				DisruptionMode: &schedulingv1alpha3.DisruptionMode{Single: &schedulingv1alpha3.SingleDisruptionMode{}},
			},
		}
		createPodGroup(ctx, pgSingle)
		defer deletePodGroup(ctx, pgSingle.Name)

		ginkgo.By("Creating pods for PG-single")

		single1 := makePod(nodeName, "single1", pgSingleName, lowPriorityName)
		single1, err := cs.CoreV1().Pods(ns).Create(ctx, single1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod single1")

		single2 := makePod(nodeName, "single2", pgSingleName, lowPriorityName)
		single2, err = cs.CoreV1().Pods(ns).Create(ctx, single2, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod single2")

		ginkgo.By("Verifying all low priority pods are running")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, single1.Name, ns), "pod single1 failed to run")
		framework.ExpectNoError(e2epod.WaitForPodNameRunningInNamespace(ctx, cs, single2.Name, ns), "pod single2 failed to run")

		ginkgo.By("Creating high priority individual pod")
		hp1 := makePod(nodeName, "hp1", "", highPriorityName)
		hp1, err = cs.CoreV1().Pods(ns).Create(ctx, hp1, metav1.CreateOptions{})
		framework.ExpectNoError(err, "failed to create pod hp1")

		ginkgo.By("Verifying high priority pod is running")
		verifyPodRunningOnNode(ctx, hp1.Name, nodeName)

		ginkgo.By("Verifying at least one pod in PG-single is preempted and one remains running")

		p1Preempted := isPodPreempted(ctx, single1.Name)
		p2Preempted := isPodPreempted(ctx, single2.Name)

		if !p1Preempted && !p2Preempted {
			ginkgo.Fail("expected at least one pod from PG-single to be preempted")
		}
		if p1Preempted && p2Preempted {
			ginkgo.Fail("expected at least one pod from PG-single to remain running")
		}
	})

})
