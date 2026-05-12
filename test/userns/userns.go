//go:build userns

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

package userns

import (
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
)

var (
	usernsSupported bool
	usernsOnce      sync.Once
)

// UsernsSupported returns true if unprivileged user namespaces are available
// on this host. The result is cached after the first probe.
func UsernsSupported() bool {
	usernsOnce.Do(func() {
		cmd := exec.Command("sleep", "1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		if err := cmd.Start(); err != nil {
			return
		}
		defer func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}()
		usernsSupported = true
	})
	return usernsSupported
}

// RunInUserNS re-executes the current test binary inside a new user+network
// namespace where the calling uid/gid are mapped to root. This lets tests
// create network interfaces and install nftables/iptables rules without the
// binary itself running as root on the host.
//
// If unprivileged user namespaces are unavailable the test fails with a
// message explaining how to enable them (e.g. on Ubuntu 24.04).
//
// extraFlags may include additional CLONE_* flags, e.g. syscall.CLONE_NEWNET.
//
// Usage:
//
//	func TestFoo(t *testing.T) {
//	    userns.RunInUserNS(t, testFoo_Namespaced, syscall.CLONE_NEWNET)
//	}
//	func testFoo_Namespaced(t *testing.T) { /* runs as root inside netns */ }
func RunInUserNS(t *testing.T, f func(t *testing.T), extraFlags ...uintptr) {
	t.Helper()

	const envKey = "KUBE_TEST_USERNS_SUBPROCESS"

	// Already inside the re-executed subprocess: run the real test body.
	if os.Getenv(envKey) == "1" {
		t.Run("subprocess", f)
		return
	}

	if !UsernsSupported() {
		t.Fail()
		t.Log("unprivileged user namespaces are not available on this host " +
			"(on Ubuntu 24.04: sysctl -w kernel.apparmor_restrict_unprivileged_userns=0)")
		return
	}

	// os.Executable returns the path to the current test binary reliably.
	testBin, err := os.Executable()
	if err != nil {
		t.Fatalf("could not determine test binary path: %v", err)
	}

	// Forward all original test flags so the subprocess sees the same test
	// environment, then narrow execution to just this test.
	args := append(os.Args[1:], "-test.run="+t.Name()+"$")
	cmd := exec.Command(testBin, args...)
	cmd.Env = append(os.Environ(), envKey+"=1")
	cmd.Stdin = os.Stdin

	cloneflags := uintptr(syscall.CLONE_NEWUSER)
	for _, f := range extraFlags {
		cloneflags |= f
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  cloneflags,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}

	out, err := cmd.CombinedOutput()
	t.Logf("\n%s", out)
	if err != nil {
		t.Fatalf("userns subprocess failed: %v", err)
	}
}
