/*
Copyright 2025 The Kubernetes Authors.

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

package statefulset

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	apitesting "k8s.io/kubernetes/pkg/api/testing"
	"k8s.io/kubernetes/pkg/apis/apps"
	api "k8s.io/kubernetes/pkg/apis/core"
	"k8s.io/utils/ptr"
)

var apiVersions = []string{"v1", "v1beta1", "v1beta2"}

func TestDeclarativeValidate(t *testing.T) {
	for _, apiVersion := range apiVersions {
		t.Run(apiVersion, func(t *testing.T) {
			testDeclarativeValidate(t, apiVersion)
		})
	}
}

func testDeclarativeValidate(t *testing.T, apiVersion string) {
	ctx := genericapirequest.WithRequestInfo(genericapirequest.NewDefaultContext(), &genericapirequest.RequestInfo{
		APIGroup:          "apps",
		APIVersion:        apiVersion,
		Resource:          "statefulsets",
		IsResourceRequest: true,
		Verb:              "create",
	})

	testCases := map[string]struct {
		input        apps.StatefulSet
		expectedErrs field.ErrorList
	}{
		"valid": {
			input: mkValidStatefulSet(),
		},
		// TODO: Add more test cases as more fields are migrated to DV
	}
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			apitesting.VerifyValidationEquivalence(t, ctx, &tc.input, Strategy, tc.expectedErrs)
		})
	}
}

func TestDeclarativeValidateUpdate(t *testing.T) {
	for _, apiVersion := range apiVersions {
		t.Run(apiVersion, func(t *testing.T) {
			testDeclarativeValidateUpdate(t, apiVersion)
		})
	}
}

func testDeclarativeValidateUpdate(t *testing.T, apiVersion string) {
	testCases := map[string]struct {
		oldObj       apps.StatefulSet
		updateObj    apps.StatefulSet
		expectedErrs field.ErrorList
	}{
		"valid update": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(),
		},
		"selector changed": {
			oldObj: mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(func(obj *apps.StatefulSet) {
				updatedSelector := map[string]string{"a": "c"}
				obj.Spec.Selector = &metav1.LabelSelector{
					MatchLabels: updatedSelector,
				}
				obj.Spec.Template.Labels = updatedSelector
			}),
			expectedErrs: field.ErrorList{
				field.Forbidden(field.NewPath("spec"), "").MarkFromImperative(),
				field.Invalid(field.NewPath("spec").Child("selector"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
	}
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			tc.oldObj.ResourceVersion = "1"
			tc.updateObj.ResourceVersion = "2"
			ctx := genericapirequest.WithRequestInfo(genericapirequest.NewDefaultContext(), &genericapirequest.RequestInfo{
				APIPrefix:         "apis",
				APIGroup:          "apps",
				APIVersion:        apiVersion,
				Resource:          "statefulsets",
				Name:              "valid-statefulset",
				IsResourceRequest: true,
				Verb:              "update",
			})
			apitesting.VerifyUpdateValidationEquivalence(t, ctx, &tc.updateObj, &tc.oldObj, Strategy, tc.expectedErrs)
		})
	}
}

func mkValidStatefulSet(tweaks ...func(obj *apps.StatefulSet)) apps.StatefulSet {
	validSelector := map[string]string{"a": "b"}
	obj := apps.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "valid-statefulset",
			Namespace: metav1.NamespaceDefault,
		},
		Spec: apps.StatefulSetSpec{
			Replicas:            1,
			ServiceName:         "valid-service",
			PodManagementPolicy: apps.OrderedReadyPodManagement,
			Selector: &metav1.LabelSelector{
				MatchLabels: validSelector,
			},
			Template: api.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: validSelector,
				},
				Spec: api.PodSpec{
					RestartPolicy:                 api.RestartPolicyAlways,
					DNSPolicy:                     api.DNSClusterFirst,
					Containers:                    []api.Container{{Name: "abc", Image: "image", ImagePullPolicy: "IfNotPresent", TerminationMessagePolicy: api.TerminationMessageReadFile}},
					TerminationGracePeriodSeconds: ptr.To[int64](30),
				},
			},
			UpdateStrategy: apps.StatefulSetUpdateStrategy{
				Type: apps.RollingUpdateStatefulSetStrategyType,
			},
		},
	}
	for _, tweak := range tweaks {
		tweak(&obj)
	}
	return obj
}
