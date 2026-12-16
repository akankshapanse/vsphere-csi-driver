/*
Copyright 2026 The Kubernetes Authors.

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

package cnsnodevmbatchattachment

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const testUsedByKey = cnsoperatortypes.UsedByVMAnnotationPrefix + "test-uuid"

// usedByCheckingVolumeManager records, for each volume it is asked to attach, the used-by annotation
// that the PVC had on the API server at the time of the attach call. It returns the configured results.
type usedByCheckingVolumeManager struct {
	unittestcommon.MockVolumeManager
	k8sClient kubernetes.Interface
	// volumeIDToPVC maps the volumeIDs of the test to their PVC names.
	volumeIDToPVC map[string]string
	// usedByAtAttach maps a volumeID to the used-by value on its PVC at attach time ("<missing>" if
	// the key was not there).
	usedByAtAttach map[string]string
	attachedIDs    []string
	// failVolumes are the volumeIDs whose per-volume result is an error.
	failVolumes map[string]bool
	// batchErr, when set, makes the call return no results and this error.
	batchErr error
}

func (m *usedByCheckingVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	if m.usedByAtAttach == nil {
		m.usedByAtAttach = make(map[string]string)
	}
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
		pvc, err := m.k8sClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx,
			m.volumeIDToPVC[request.VolumeID], metav1.GetOptions{})
		if err != nil {
			return nil, "", err
		}
		value, ok := pvc.Annotations[testUsedByKey]
		if !ok {
			value = "<missing>"
		}
		m.usedByAtAttach[request.VolumeID] = value
	}
	if m.batchErr != nil {
		return nil, "", m.batchErr
	}
	results := make([]volumes.BatchAttachResult, 0, len(requests))
	for _, request := range requests {
		result := volumes.BatchAttachResult{VolumeID: request.VolumeID, DiskUUID: "disk-uuid-" + request.VolumeID}
		if m.failVolumes[request.VolumeID] {
			result.Error = errors.New("CNS failed to attach " + request.VolumeID)
		}
		results = append(results, result)
	}
	return results, "", nil
}

// fssTestOrchestrator is a pvcLookupOrchestrator with the given FSS and capabilities on.
type fssTestOrchestrator struct {
	*pvcLookupOrchestrator
	enabled map[string]bool
}

func (o *fssTestOrchestrator) IsFSSEnabled(ctx context.Context, featureName string) bool {
	return o.enabled[featureName]
}

// setSnapshotProtection sets the attached-disk snapshot protection capability as read at startup, and
// the shared disk FSS, for the duration of the test.
func setSnapshotProtection(t *testing.T, o *pvcLookupOrchestrator, capabilityOn, sharedDiskOn bool) {
	t.Helper()
	original := isAttachedDiskSnapshotProtectionEnabled
	t.Cleanup(func() { isAttachedDiskSnapshotProtectionEnabled = original })
	isAttachedDiskSnapshotProtectionEnabled = capabilityOn
	commonco.ContainerOrchestratorUtility = &fssTestOrchestrator{pvcLookupOrchestrator: o,
		enabled: map[string]bool{common.SharedDiskFss: sharedDiskOn}}
}

// newUsedByTestSetup returns an instance with disk-1/pvc-1 (vol-1) and disk-2/pvc-2 (vol-2) in spec and
// no status, a reconciler whose volume manager checks the used-by annotation at attach time, and a
// clientset holding pvcs. Attached-disk snapshot protection is on.
func newUsedByTestSetup(t *testing.T, pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment,
	*Reconciler, *usedByCheckingVolumeManager, *k8sFake.Clientset) {
	t.Helper()
	return newUsedByTestSetupWithProtection(t, true, pvcs...)
}

// newUsedByTestSetupWithProtection is newUsedByTestSetup with attached-disk snapshot protection on or
// off.
func newUsedByTestSetupWithProtection(t *testing.T, protectionOn bool,
	pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment, *Reconciler,
	*usedByCheckingVolumeManager, *k8sFake.Clientset) {
	t.Helper()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1),
		batchVolumeSpec("disk-2", "pvc-2", 2)}
	instance.Status.VolumeStatus = nil
	r := setTestEnvironment(&instance, false)

	cached := make(map[string]*v1.PersistentVolumeClaim)
	objects := make([]runtime.Object, 0, len(pvcs))
	for _, pvc := range pvcs {
		cached[testNamespace+"/"+pvc.Name] = pvc.DeepCopy()
		// The finalizer is patched through the controller-runtime client with an optimistic lock on the
		// copy read from the clientset, so both fakes hold the PVC with the same resourceVersion.
		patchCopy := pvc.DeepCopy()
		require.NoError(t, r.client.Create(context.TODO(), patchCopy))
		pvc = pvc.DeepCopy()
		pvc.ResourceVersion = patchCopy.ResourceVersion
		objects = append(objects, pvc)
	}
	orchestrator := &pvcLookupOrchestrator{pvcs: cached}
	usePvcLookupOrchestrator(t, orchestrator)
	setSnapshotProtection(t, orchestrator, protectionOn, true)
	clientset := k8sFake.NewClientset(objects...)

	volumeManager := &usedByCheckingVolumeManager{
		k8sClient:     clientset,
		volumeIDToPVC: map[string]string{"vol-1": "pvc-1", "vol-2": "pvc-2"},
	}
	r.volumeManager = volumeManager
	return &instance, r, volumeManager, clientset
}

func getTestPVC(t *testing.T, clientset kubernetes.Interface, name string) *v1.PersistentVolumeClaim {
	t.Helper()
	pvc, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.TODO(), name,
		metav1.GetOptions{})
	require.NoError(t, err)
	return pvc
}

// countPVCPatches returns the number of patch actions sent for the PVC.
func countPVCPatches(clientset *k8sFake.Clientset, name string) int {
	count := 0
	for _, action := range clientset.Actions() {
		patch, ok := action.(k8stesting.PatchAction)
		if ok && patch.GetResource().Resource == "persistentvolumeclaims" && patch.GetName() == name {
			count++
		}
	}
	return count
}

func TestUsedByAnnotationPatch(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		expected    k8s.PVCAnnotationPatch
	}{
		{
			name:     "no annotations",
			expected: k8s.PVCAnnotationPatch{Set: map[string]string{testUsedByKey: ""}},
		},
		{
			name:        "key absent, other VM and other annotations present",
			annotations: map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": "", "x": "y"},
			expected:    k8s.PVCAnnotationPatch{Set: map[string]string{testUsedByKey: ""}},
		},
		{
			name:        "key present with an empty value",
			annotations: map[string]string{testUsedByKey: ""},
			expected:    k8s.PVCAnnotationPatch{},
		},
		{
			name:        "key present with a disk mode",
			annotations: map[string]string{testUsedByKey: "dependent_persistent"},
			expected:    k8s.PVCAnnotationPatch{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: tt.annotations}}
			assert.Equal(t, tt.expected, usedByAnnotationPatch(pvc, testUsedByKey))
		})
	}
}

func TestAddUsedByAnnotationBeforeAttach(t *testing.T) {
	ctx := context.TODO()

	t.Run("adds the key with an empty value and keeps other annotations", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", false)
		pvc.Annotations = map[string]string{"keep": "yes"}
		clientset := k8sFake.NewClientset(pvc)
		require.NoError(t, addUsedByAnnotationBeforeAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, map[string]string{"keep": "yes", testUsedByKey: ""}, got.Annotations)
		assert.Empty(t, got.Finalizers, "the finalizer is not added before the attach")
	})

	for name, value := range map[string]string{"empty value": "", "disk mode": "dependent_persistent"} {
		t.Run("key already present with "+name+" is not written", func(t *testing.T) {
			pvc := batchTestPVC("pvc-1", false)
			pvc.Annotations = map[string]string{testUsedByKey: value}
			clientset := k8sFake.NewClientset(pvc)
			require.NoError(t, addUsedByAnnotationBeforeAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
			assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
			assert.Equal(t, value, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
		})
	}

	t.Run("a conflict re-reads the PVC and retries", func(t *testing.T) {
		clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", false))
		var conflicts atomic.Int32
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				if conflicts.Add(1) == 1 {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
						"pvc-1", errors.New("the object has been modified"))
				}
				return false, nil, nil
			})
		require.NoError(t, addUsedByAnnotationBeforeAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
		assert.Equal(t, int32(2), conflicts.Load())
		gets := 0
		for _, action := range clientset.Actions() {
			if action.GetVerb() == "get" && action.GetResource().Resource == "persistentvolumeclaims" {
				gets++
			}
		}
		assert.Equal(t, 2, gets, "the PVC is read again after the conflict")
		assert.Contains(t, getTestPVC(t, clientset, "pvc-1").Annotations, testUsedByKey)
	})

	t.Run("a PVC that is not found returns an error", func(t *testing.T) {
		err := addUsedByAnnotationBeforeAttach(ctx, k8sFake.NewClientset(), "pvc-1", testNamespace, "test-uuid")
		require.Error(t, err)
		assert.True(t, apierrors.IsNotFound(err), "the NotFound error is wrapped: %v", err)
	})
}

func TestProcessBatchAttachWritesUsedByBeforeAttach(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetup(t,
		batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"vol-1": "", "vol-2": ""}, volumeManager.usedByAtAttach,
		"each PVC has the VM's used-by annotation when CNS is called")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")

	got := &v1.PersistentVolumeClaim{}
	require.NoError(t, r.client.Get(context.TODO(), crclient.ObjectKey{Namespace: testNamespace, Name: "pvc-1"}, got))
	assert.True(t, controllerutil.ContainsFinalizer(got, cnsoperatortypes.CNSPvcFinalizer),
		"the finalizer is still added after a successful attach")
}

func TestProcessBatchAttachKeepsExistingUsedByValue(t *testing.T) {
	pvc1 := batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
	pvc1.Annotations = map[string]string{testUsedByKey: "independent_persistent"}
	instance, r, volumeManager, clientset := newUsedByTestSetup(t, pvc1,
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance, map[string]string{"pvc-1": "vol-1"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"vol-1": "independent_persistent"}, volumeManager.usedByAtAttach)
	assert.Equal(t, "independent_persistent", getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey],
		"the value is not blanked after the attach")
	assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"), "the PVC is not written at all")
}

func TestProcessBatchAttachLeavesOutPVCWhoseUsedByCannotBeWritten(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	clientset.PrependReactor("patch", "persistentvolumeclaims", failPVCRequest("pvc-2"))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pvc-2")
	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "pvc-2 is not attached")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "before attaching its disk")
}

func TestProcessBatchAttachFailureKeepsUsedByWithoutFinalizer(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer), batchTestPVC("pvc-2", false))
	volumeManager.failVolumes = map[string]bool{"vol-2": true}

	// A failed per-volume result is reported in the status entry, not as an error of the call.
	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"}))
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "CNS failed to attach vol-2")
	got := getTestPVC(t, clientset, "pvc-2")
	assert.Contains(t, got.Annotations, testUsedByKey, "the annotation is kept after a failed attach")
	assert.Empty(t, got.Finalizers, "no finalizer is added after a failed attach")
}

func TestProcessBatchAttachMarksVolumesWithoutResult(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	volumeManager.batchErr = errors.New("timed out waiting for the CNS task")
	// disk-1 was attached by an earlier reconcile.
	updateInstanceVolumeStatus(context.TODO(), instance, "disk-1", "pvc-1", "vol-1", "disk-uuid-vol-1", nil,
		v1alpha1.ConditionAttached, "")

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timed out waiting for the CNS task")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "no attach result for volume vol-2 of PVC pvc-2")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "timed out waiting for the CNS task")
	assert.Contains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)
}

// TestStaleEntryOfVolumeWithoutResultRemovesUsedBy shows that the AttachFailed entry written for a
// volume with no attach result lets the stale-entry path remove the used-by annotation once the volume
// leaves the spec.
func TestStaleEntryOfVolumeWithoutResultRemovesUsedBy(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[1:]
	volumeManager.batchErr = errors.New("timed out waiting for the CNS task")
	require.Error(t, r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-2": "vol-2"}))
	require.Contains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)

	// The volume leaves the spec before the next reconcile, and its disk is not on the VM.
	instance.Spec.Volumes = nil
	failedPVCs, _, _ := removeStaleEntriesFromInstanceStatus(context.TODO(), r.client, clientset,
		r.cnsOperatorClient, instance, map[string]volumeToDetach{}, map[string]error{}, map[string]string{},
		map[string]error{}, map[string]bool{})
	assert.Empty(t, failedPVCs)
	assert.NotContains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)
	assert.Nil(t, findVolumeStatus(instance, "disk-2"), "the stale entry is removed")
}

func TestIsSnapshotProtectionOn(t *testing.T) {
	for _, tt := range []struct {
		capabilityOn, sharedDiskOn, expected bool
	}{
		{true, true, true},
		{true, false, false},
		{false, true, false},
		{false, false, false},
	} {
		orchestrator := &pvcLookupOrchestrator{}
		usePvcLookupOrchestrator(t, orchestrator)
		setSnapshotProtection(t, orchestrator, tt.capabilityOn, tt.sharedDiskOn)
		assert.Equal(t, tt.expected, isSnapshotProtectionOn(context.TODO()),
			"capability %t, shared disk FSS %t", tt.capabilityOn, tt.sharedDiskOn)
	}
}

// TestProcessBatchAttachWithProtectionOffWritesUsedByAfterAttach shows that with attached-disk snapshot
// protection off, the used-by annotation is written after the attach, as before.
func TestProcessBatchAttachWithProtectionOffWritesUsedByAfterAttach(t *testing.T) {
	pvc1 := batchTestPVC("pvc-1", false)
	instance, r, volumeManager, clientset := newUsedByTestSetupWithProtection(t, false, pvc1,
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]string{"vol-1": "<missing>"}, volumeManager.usedByAtAttach,
		"the annotation is not written before the attach")
	assert.Equal(t, "", getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assert.Contains(t, getTestPVC(t, clientset, "pvc-1").Annotations, testUsedByKey,
		"the annotation is written after the attach")
	got := &v1.PersistentVolumeClaim{}
	require.NoError(t, r.client.Get(context.TODO(), crclient.ObjectKey{Namespace: testNamespace, Name: "pvc-1"}, got))
	assert.True(t, controllerutil.ContainsFinalizer(got, cnsoperatortypes.CNSPvcFinalizer))
}

// TestProcessBatchAttachWithProtectionOffWritesNoEntryWithoutResult shows that with attached-disk
// snapshot protection off, a volume with no attach result gets no status entry, as before.
func TestProcessBatchAttachWithProtectionOffWritesNoEntryWithoutResult(t *testing.T) {
	instance, r, volumeManager, clientset := newUsedByTestSetupWithProtection(t, false,
		batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false))
	volumeManager.batchErr = errors.New("timed out waiting for the CNS task")

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Nil(t, findVolumeStatus(instance, "disk-1"))
	assert.Nil(t, findVolumeStatus(instance, "disk-2"))
	assert.NotContains(t, getTestPVC(t, clientset, "pvc-1").Annotations, testUsedByKey)
	assert.NotContains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)
}
