//go:build !windows

package main

import (
	"os/exec"
	"syscall"
)

// ownGroup starts cmd in its own process group, so stopGroup also reaches the children
// it starts: `aws ssm start-session` runs session-manager-plugin, which would otherwise
// keep the port-forward open after aws itself has stopped.
func ownGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// stopGroup sends sig to cmd's whole process group.
func stopGroup(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd.Process == nil {
		return nil
	}
	return syscall.Kill(-cmd.Process.Pid, sig)
}
