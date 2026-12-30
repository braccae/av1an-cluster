package schedule

import (
	"testing"
	"time"
)

func TestActiveWindowDaytimeAndOvernight(t *testing.T) {
	sched := Schedule{
		Enabled:  true,
		Timezone: "UTC",
		Windows: []Window{
			{Days: []string{"mon"}, Start: "22:00", End: "06:00", MaxConcurrent: 2},
			{Days: []string{"wed"}, Start: "09:00", End: "17:00", MaxConcurrent: 1},
		},
	}
	if err := sched.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Monday 23:30 UTC -> inside Monday overnight window.
	monNight := time.Date(2026, 12, 28, 23, 30, 0, 0, time.UTC)
	w, ok := sched.ActiveWindow(monNight)
	if !ok || w.MaxConcurrent != 2 {
		t.Fatalf("expected active Monday night window, got ok=%v w=%+v", ok, w)
	}

	// Tuesday 03:00 UTC -> continuation of Monday overnight window.
	tueEarly := time.Date(2026, 12, 29, 3, 0, 0, 0, time.UTC)
	if _, ok := sched.ActiveWindow(tueEarly); !ok {
		t.Fatalf("expected Tuesday 03:00 UTC to match Monday overnight wrap")
	}

	// Tuesday 10:00 UTC -> outside all windows.
	tueMid := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	if _, ok := sched.ActiveWindow(tueMid); ok {
		t.Fatalf("expected Tuesday 10:00 UTC to be inactive")
	}

	// Wednesday 12:00 UTC -> inside daytime window.
	wedNoon := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	w, ok = sched.ActiveWindow(wedNoon)
	if !ok || w.MaxConcurrent != 1 {
		t.Fatalf("expected active Wednesday window, got ok=%v w=%+v", ok, w)
	}
}

func TestDisabledScheduleAlwaysActive(t *testing.T) {
	sched := Schedule{Enabled: false}
	if _, ok := sched.ActiveWindow(time.Now()); !ok {
		t.Fatalf("disabled schedule should always allow encoding")
	}
}

func TestParseCompactWindows(t *testing.T) {
	wins, err := ParseCompactWindows("22:00-06:00, 12:00-14:00")
	if err != nil {
		t.Fatalf("ParseCompactWindows: %v", err)
	}
	if len(wins) != 2 || wins[0].Start != "22:00" || wins[0].End != "06:00" || wins[1].End != "14:00" {
		t.Fatalf("unexpected parsed windows: %+v", wins)
	}
	if _, err := ParseCompactWindows("bad"); err == nil {
		t.Fatalf("expected error for malformed window")
	}
}
