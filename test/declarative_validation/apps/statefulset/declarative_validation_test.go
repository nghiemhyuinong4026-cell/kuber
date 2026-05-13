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
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/test/coverage"
	"k8s.io/apimachinery/pkg/util/validation/field"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/registry/rest"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	validationmetrics "k8s.io/apiserver/pkg/validation"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/component-base/metrics/testutil"
	apitesting "k8s.io/kubernetes/pkg/api/testing"
	"k8s.io/kubernetes/pkg/apis/apps"
	api "k8s.io/kubernetes/pkg/apis/core"
	registry "k8s.io/kubernetes/pkg/registry/apps/statefulset"
	"k8s.io/utils/ptr"
)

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
		skipVersions []string
		allRulesOnly bool
	}{
		"valid": {
			input: mkValidStatefulSet(),
		},
		"selector required": {
			input: mkValidStatefulSet(tweakSelectorLabels(nil)),
			expectedErrs: field.ErrorList{
				field.Required(field.NewPath("spec").Child("selector"), "").MarkCoveredByDeclarative().MarkAlpha(),
				field.Invalid(field.NewPath("spec").Child("template").Child("metadata").Child("labels"), nil, "").MarkFromImperative(),
			},
			skipVersions: []string{"v1beta1"},
			allRulesOnly: true,
		},
	}
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			for _, version := range tc.skipVersions {
				if apiVersion == version {
					t.Skipf("not applicable to %s", apiVersion)
				}
			}
			if tc.allRulesOnly {
				verifyDeclarativeValidateAllRules(t, ctx, apiVersion, &tc.input, tc.expectedErrs)
				return
			}
			apitesting.VerifyValidationEquivalence(t, ctx, &tc.input, registry.Strategy, tc.expectedErrs)
		})
	}
}

func verifyDeclarativeValidateAllRules(t *testing.T, ctx context.Context, apiVersion string, input *apps.StatefulSet, expectedErrs field.ErrorList) {
	t.Helper()

	testCtx := rest.WithAllDeclarativeEnforcedForTest(ctx)
	legacyregistry.Reset()
	defer legacyregistry.Reset()
	validationmetrics.ResetValidationMetricsInstance()
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.DeclarativeValidation:     true,
		features.DeclarativeValidationBeta: true,
	})

	errs := registry.Strategy.Validate(testCtx, input)
	errs = registry.Strategy.ValidateDeclaratively(
		testCtx,
		input,
		nil,
		errs,
		operation.Create,
		registry.Strategy.DeclarativeValidationConfig(testCtx, input, nil),
	)

	field.ErrorMatcher{}.ByType().ByOrigin().ByField().ByValidationStabilityLevel().BySource().Test(t, expectedErrs, errs)
	coverage.RecordObservedRules(schema.GroupVersionKind{Group: "apps", Version: apiVersion, Kind: "StatefulSet"}, errs)
	testutil.AssertVectorCount(t, "apiserver_validation_declarative_validation_mismatch_total", nil, 0)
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
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakSelectorLabels(map[string]string{"a": "c"})),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("selector"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"selector set from unset": {
			oldObj:    mkValidStatefulSet(tweakSelectorLabels(nil)),
			updateObj: mkValidStatefulSet(),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("selector"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"selector unset from set": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakSelectorLabels(map[string]string{})),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("selector"), nil, "").MarkFromImperative(),
				field.Invalid(field.NewPath("spec").Child("selector"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"serviceName changed": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakServiceName("other-service")),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("serviceName"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"serviceName set from unset": {
			oldObj:    mkValidStatefulSet(tweakServiceName("")),
			updateObj: mkValidStatefulSet(),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("serviceName"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"serviceName unset from set": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakServiceName("")),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("serviceName"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"podManagementPolicy changed": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakPodManagementPolicy(apps.ParallelPodManagement)),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("podManagementPolicy"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"podManagementPolicy set from unset": {
			oldObj:    mkValidStatefulSet(tweakPodManagementPolicy("")),
			updateObj: mkValidStatefulSet(),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("podManagementPolicy"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"podManagementPolicy unset from set": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakPodManagementPolicy("")),
			expectedErrs: field.ErrorList{
				field.Required(field.NewPath("spec").Child("podManagementPolicy"), "").MarkFromImperative(),
				field.Invalid(field.NewPath("spec").Child("podManagementPolicy"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"volumeClaimTemplates changed": {
			oldObj:    mkValidStatefulSet(tweakVolumeClaimTemplate("pvc-abc", "1Gi")),
			updateObj: mkValidStatefulSet(tweakVolumeClaimTemplate("pvc-abc", "2Gi")),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("volumeClaimTemplates"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"volumeClaimTemplates set from unset": {
			oldObj:    mkValidStatefulSet(),
			updateObj: mkValidStatefulSet(tweakVolumeClaimTemplate("pvc-abc", "1Gi")),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("volumeClaimTemplates"), nil, "").WithOrigin("immutable").MarkAlpha(),
			},
		},
		"volumeClaimTemplates unset from set": {
			oldObj:    mkValidStatefulSet(tweakVolumeClaimTemplate("pvc-abc", "1Gi")),
			updateObj: mkValidStatefulSet(),
			expectedErrs: field.ErrorList{
				field.Invalid(field.NewPath("spec").Child("volumeClaimTemplates"), nil, "").WithOrigin("immutable").MarkAlpha(),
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
			apitesting.VerifyUpdateValidationEquivalence(t, ctx, &tc.updateObj, &tc.oldObj, registry.Strategy, tc.expectedErrs)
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

func tweakSelectorLabels(labels map[string]string) func(obj *apps.StatefulSet) {
	return func(obj *apps.StatefulSet) {
		if labels == nil {
			obj.Spec.Selector = nil
			return
		}
		obj.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		obj.Spec.Template.Labels = labels
	}
}

func tweakServiceName(serviceName string) func(obj *apps.StatefulSet) {
	return func(obj *apps.StatefulSet) {
		obj.Spec.ServiceName = serviceName
	}
}

func tweakPodManagementPolicy(policy apps.PodManagementPolicyType) func(obj *apps.StatefulSet) {
	return func(obj *apps.StatefulSet) {
		obj.Spec.PodManagementPolicy = policy
	}
}

func tweakVolumeClaimTemplate(name, storage string) func(obj *apps.StatefulSet) {
	return func(obj *apps.StatefulSet) {
		obj.Spec.VolumeClaimTemplates = []api.PersistentVolumeClaim{{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: api.PersistentVolumeClaimSpec{
				AccessModes: []api.PersistentVolumeAccessMode{api.ReadWriteOnce},
				Resources: api.VolumeResourceRequirements{
					Requests: api.ResourceList{
						api.ResourceStorage: resource.MustParse(storage),
					},
				},
			},
		}}
		obj.Spec.Template.Spec.Containers[0].VolumeMounts = []api.VolumeMount{{
			Name:      name,
			MountPath: "/data",
		}}
	}
}
