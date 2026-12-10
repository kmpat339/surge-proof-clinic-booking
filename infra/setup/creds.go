package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/charmbracelet/huh"
)

// Learner Lab credentials are temporary (about 4 hours), so the wizard checks them on
// every run and asks for a fresh set only when they are missing or expired.

type identity struct {
	Account string `json:"Account"`
	Arn     string `json:"Arn"`
}

// who is the short form of the caller, e.g. "voclabs/user5436414=..." with the account masked.
func (id identity) who() string {
	arn := id.Arn
	if i := strings.Index(arn, ":assumed-role/"); i >= 0 {
		arn = arn[i+len(":assumed-role/"):]
	}
	return fmt.Sprintf("%s (account …%s)", arn, last4(id.Account))
}

func last4(s string) string {
	if len(s) <= 4 {
		return s
	}
	return s[len(s)-4:]
}

func (a *App) identity(ctx context.Context) (identity, error) {
	out, err := a.run.Output(ctx, "", "aws", "sts", "get-caller-identity", "--output", "json")
	if err != nil {
		return identity{}, err
	}
	var id identity
	return id, json.Unmarshal([]byte(out), &id)
}

// ensureCreds returns the caller, asking for new credentials when the current ones don't
// work and a person is at the terminal.
func (a *App) ensureCreds(ctx context.Context) (identity, error) {
	id, err := a.identity(ctx)
	if err == nil {
		return id, nil
	}
	reason := credsProblem(err)
	if !a.ui.TTY() {
		return identity{}, fmt.Errorf("AWS credentials %s. Run ./setup.sh creds in a terminal, or copy them from Learner Lab (AWS Details) into ~/.aws/credentials", reason)
	}
	a.ui.Warn("AWS credentials %s", reason)
	if err := a.promptCreds(ctx); err != nil {
		return identity{}, err
	}
	return a.identity(ctx)
}

func credsProblem(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "ExpiredToken"):
		return "have expired (Learner Lab sessions last about 4 hours)"
	case strings.Contains(msg, "Unable to locate credentials"):
		return "are missing"
	case strings.Contains(msg, "InvalidClientTokenId"), strings.Contains(msg, "SignatureDoesNotMatch"):
		return "are not valid (copied incompletely?)"
	default:
		return "don't work: " + lastLines(msg, 1)
	}
}

// promptCreds asks for the "AWS CLI" block from Learner Lab and saves it as the default profile.
func (a *App) promptCreds(ctx context.Context) error {
	a.ui.Info("In Learner Lab: Start Lab → AWS Details → AWS CLI: Show, then copy the whole block.")
	var block string
	field := huh.NewText().
		Title("Paste the AWS CLI block").
		Description("[default] / aws_access_key_id=... / aws_secret_access_key=... / aws_session_token=...  (saved to ~/.aws/credentials, never into the repo)").
		CharLimit(8000).
		Lines(6).
		Value(&block).
		Validate(func(s string) error { _, err := parseCredsBlock(s); return err })
	if err := huh.NewForm(huh.NewGroup(field)).Run(); err != nil {
		return err
	}
	kv, _ := parseCredsBlock(block)
	path, err := writeDefaultCreds(kv)
	if err != nil {
		return err
	}
	a.ui.OK("saved to %s (default profile, readable only by you)", path)
	return nil
}

var credLine = regexp.MustCompile(`^\s*(aws_access_key_id|aws_secret_access_key|aws_session_token)\s*=\s*(\S+)\s*$`)

// parseCredsBlock reads the three keys from a pasted block; anything else is ignored.
func parseCredsBlock(s string) (map[string]string, error) {
	kv := map[string]string{}
	for _, line := range strings.Split(s, "\n") {
		if m := credLine.FindStringSubmatch(line); m != nil {
			kv[m[1]] = m[2]
		}
	}
	var missing []string
	for _, k := range []string{"aws_access_key_id", "aws_secret_access_key", "aws_session_token"} {
		if kv[k] == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return nil, errors.New("missing " + strings.Join(missing, ", "))
	}
	return kv, nil
}

// writeDefaultCreds replaces the [default] section of ~/.aws/credentials, keeps every other
// profile, backs up the old file once per run and makes it readable only by the user.
func writeDefaultCreds(kv map[string]string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(home, ".aws")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "credentials")
	old, _ := os.ReadFile(path)
	if len(old) > 0 {
		if err := os.WriteFile(path+".bak", old, 0o600); err != nil {
			return "", err
		}
	}
	if err := os.WriteFile(path, []byte(upsertDefault(string(old), kv)), 0o600); err != nil {
		return "", err
	}
	return path, os.Chmod(path, 0o600) // WriteFile keeps an existing file's mode
}

// upsertDefault returns the credentials file with [default] replaced by kv.
func upsertDefault(file string, kv map[string]string) string {
	var out []string
	inDefault, wrote := false, false
	section := []string{"[default]",
		"aws_access_key_id=" + kv["aws_access_key_id"],
		"aws_secret_access_key=" + kv["aws_secret_access_key"],
		"aws_session_token=" + kv["aws_session_token"],
	}
	for _, line := range strings.Split(file, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "[") && strings.HasSuffix(t, "]") {
			inDefault = t == "[default]"
			if inDefault {
				out = append(out, section...)
				wrote = true
				continue
			}
		}
		if inDefault {
			continue // drop the old default section's lines
		}
		out = append(out, line)
	}
	result := strings.TrimRight(strings.Join(out, "\n"), "\n")
	if !wrote {
		if result != "" {
			result += "\n\n"
		}
		result += strings.Join(section, "\n")
	}
	return result + "\n"
}
