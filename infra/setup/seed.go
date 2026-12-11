package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/huh"
)

// A fresh deploy has an empty slot table. ./setup.sh seed fills it (and resets it
// between runs) with Khush's seed program, src/seed: it wipes the table, then writes
// clinics x types x slots-per-type open slots (slotstore.DemoSlots, the same IDs the
// Locust suite expects). The size is kept in .clinic/seed.json, where locust/run.sh
// reads it, so the load test always asks for slots that exist.

type seedSize struct {
	Table        string `json:"table"`
	Clinics      int    `json:"clinics"`
	Types        string `json:"types"`
	SlotsPerType int    `json:"slots_per_type"`
	SeededUTC    string `json:"seeded_utc,omitempty"`
}

const defaultTypes = "covid-vaccine,flu-shot" // slotstore.DefaultTypes

func (s seedSize) total() int {
	return s.Clinics * len(strings.Split(s.Types, ",")) * s.SlotsPerType
}

func (s seedSize) String() string {
	return fmt.Sprintf("%d clinics × %d types × %d slots = %d open slots", s.Clinics, len(strings.Split(s.Types, ",")), s.SlotsPerType, s.total())
}

func (a *App) seedFile() string { return a.path(".clinic", "seed.json") }

func (a *App) lastSeed() (seedSize, bool) {
	var s seedSize
	data, err := os.ReadFile(a.seedFile())
	return s, err == nil && json.Unmarshal(data, &s) == nil && s.Clinics > 0
}

// seedArgs is the size from the command line, or asks for it on a terminal, starting
// from the last seed (or 3 clinics x 2 types x 8 slots, the API's demo size).
func (a *App) seedArgs() (seedSize, error) {
	s := seedSize{Clinics: 3, Types: defaultTypes, SlotsPerType: 8}
	if last, ok := a.lastSeed(); ok {
		s = last
	}
	o := a.opts
	if o.clinics > 0 || o.slotsPerType > 0 || o.types != "" || !a.ui.TTY() {
		if o.clinics > 0 {
			s.Clinics = o.clinics
		}
		if o.slotsPerType > 0 {
			s.SlotsPerType = o.slotsPerType
		}
		if o.types != "" {
			s.Types = o.types
		}
		return s, nil
	}
	clinics, perType, types := strconv.Itoa(s.Clinics), strconv.Itoa(s.SlotsPerType), s.Types
	form := huh.NewForm(huh.NewGroup(
		huh.NewInput().Title("Clinics").Description("clinic-1 … clinic-N").Value(&clinics).Validate(positive),
		huh.NewInput().Title("Appointment types").Description("comma-separated").Value(&types).
			Validate(func(v string) error {
				if strings.TrimSpace(v) == "" {
					return errors.New("at least one type")
				}
				return nil
			}),
		huh.NewInput().Title("Slots per type, per clinic").
			Description("E1 spread needs plenty (bookings/s × run length); E2 / concentrated wants few").
			Value(&perType).Validate(positive),
	))
	if err := form.Run(); err != nil {
		return s, err
	}
	s.Clinics, _ = strconv.Atoi(clinics)
	s.SlotsPerType, _ = strconv.Atoi(perType)
	s.Types = strings.ReplaceAll(types, " ", "")
	return s, nil
}

// seed is ./setup.sh seed: wipe the slot table and fill it with open slots.
func (a *App) seed(ctx context.Context) error {
	ui := a.ui
	ui.Header("Seed the slot table")
	if _, err := os.Stat(a.path("src", "seed")); err != nil {
		return errors.New("src/seed isn't in this checkout: pull main (Khush's seed program)")
	}

	// the table: --table (e.g. DynamoDB Local with DYNAMODB_ENDPOINT), or the deployed one
	table, api := a.opts.table, ""
	if table == "" {
		if _, err := a.ensureCreds(ctx); err != nil {
			return err
		}
		outs, err := a.outputs(ctx)
		if err != nil || !a.stackRunning(ctx, outs) {
			return errors.New("nothing is deployed: ./setup.sh deploy first (or --table for a local table)")
		}
		table, api = str(outs, "table_name"), str(outs, "alb_url")
	}

	size, err := a.seedArgs()
	if err != nil {
		return err
	}
	size.Table = table
	if err := a.runSeed(ctx, size); err != nil {
		return err
	}

	if api != "" {
		first := strings.Split(size.Types, ",")[0]
		body, err := getBody(ctx, fmt.Sprintf("%s/clinics/clinic-1/slots?type=%s", api, first))
		var slots []json.RawMessage
		if err == nil && json.Unmarshal(body, &slots) == nil {
			ui.OK("the API now lists %d open %s slots at clinic-1 (want %d)", len(slots), first, size.SlotsPerType)
		}
	}
	ui.Box("Seeded", [][2]string{
		{"table", table},
		{"slots", size.String()},
		{"locust", "locust/run.sh uses this size automatically (from .clinic/seed.json)"},
		{"reset", "run ./setup.sh seed again before each experiment run"},
	})
	return nil
}

// runSeed runs src/seed and records the size for locust/run.sh.
func (a *App) runSeed(ctx context.Context, s seedSize) error {
	log, err := a.run.Log("seed")
	if err != nil {
		return err
	}
	defer log.Close()
	live := a.ui.Live("seeding " + s.Table)
	live.Set("%s (wipes the table first)", s)
	// DYNAMODB_ENDPOINT, if set, reaches the seed program through the environment (DynamoDB Local)
	if err := a.run.Run(ctx, log, a.root, nil, "go", "run", "./src/seed", "-table", s.Table,
		"-clinics", strconv.Itoa(s.Clinics), "-types", s.Types, "-slots-per-type", strconv.Itoa(s.SlotsPerType)); err != nil {
		live.Stop(false, "")
		return stepError(log, err)
	}
	live.Stop(true, "%s", s)

	s.SeededUTC = time.Now().UTC().Format(time.RFC3339)
	data, _ := json.MarshalIndent(s, "", "  ")
	if err := os.MkdirAll(filepath.Dir(a.seedFile()), 0o700); err != nil {
		return err
	}
	return os.WriteFile(a.seedFile(), append(data, '\n'), 0o644)
}
