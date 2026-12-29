package schedule

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Window defines a recurring local/timezone time window during which a worker may lease jobs.
type Window struct {
	Days          []string `json:"days,omitempty"` // e.g. ["mon","tue"]; empty = every day
	Start         string   `json:"start"`          // 24h "HH:MM"
	End           string   `json:"end"`            // 24h "HH:MM" (may wrap past midnight)
	MaxConcurrent int      `json:"max_concurrent,omitempty"`
	ThrottleArgs  []string `json:"throttle_args,omitempty"`
}

// Schedule gates worker job leasing and optional throttling to configured time windows.
type Schedule struct {
	Enabled  bool     `json:"enabled"`
	Timezone string   `json:"timezone,omitempty"` // IANA name (e.g. "America/New_York"); empty = Local
	Windows  []Window `json:"windows,omitempty"`
}

var dayMap = map[string]time.Weekday{
	"sun": time.Sunday, "sunday": time.Sunday,
	"mon": time.Monday, "monday": time.Monday,
	"tue": time.Tuesday, "tuesday": time.Tuesday,
	"wed": time.Wednesday, "wednesday": time.Wednesday,
	"thu": time.Thursday, "thursday": time.Thursday,
	"fri": time.Friday, "friday": time.Friday,
	"sat": time.Saturday, "saturday": time.Saturday,
}

func parseHHMM(s string) (int, error) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid time %q (expected HH:MM)", s)
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, fmt.Errorf("invalid time %q (expected 00:00..23:59)", s)
	}
	return h*60 + m, nil
}

func (s Schedule) Validate() error {
	if !s.Enabled {
		return nil
	}
	if s.Timezone != "" {
		if _, err := time.LoadLocation(s.Timezone); err != nil {
			return fmt.Errorf("invalid timezone %q: %w", s.Timezone, err)
		}
	}
	for i, w := range s.Windows {
		if _, err := parseHHMM(w.Start); err != nil {
			return fmt.Errorf("window %d start: %w", i, err)
		}
		if _, err := parseHHMM(w.End); err != nil {
			return fmt.Errorf("window %d end: %w", i, err)
		}
		for _, d := range w.Days {
			if _, ok := dayMap[strings.ToLower(strings.TrimSpace(d))]; !ok {
				return fmt.Errorf("window %d invalid day %q", i, d)
			}
		}
	}
	return nil
}

// ActiveWindow returns the first matching active window for now, or (Window{}, true) when disabled.
func (s Schedule) ActiveWindow(now time.Time) (Window, bool) {
	if !s.Enabled {
		return Window{}, true
	}
	if len(s.Windows) == 0 {
		return Window{}, false
	}

	loc := time.Local
	if s.Timezone != "" {
		if loaded, err := time.LoadLocation(s.Timezone); err == nil {
			loc = loaded
		}
	}
	localNow := now.In(loc)
	curMin := localNow.Hour()*60 + localNow.Minute()
	curDay := localNow.Weekday()
	prevDay := (curDay + 6) % 7

	for _, w := range s.Windows {
		startMin, err1 := parseHHMM(w.Start)
		endMin, err2 := parseHHMM(w.End)
		if err1 != nil || err2 != nil {
			continue
		}
		if startMin == endMin {
			// Full 24h window for matching days.
			if dayAllowed(w.Days, curDay) {
				return w, true
			}
			continue
		}
		if startMin < endMin {
			// Same-day window: [start, end)
			if curMin >= startMin && curMin < endMin && dayAllowed(w.Days, curDay) {
				return w, true
			}
		} else {
			// Overnight window: [start, 24:00) on start day, or [00:00, end) on following day.
			if curMin >= startMin && dayAllowed(w.Days, curDay) {
				return w, true
			}
			if curMin < endMin && dayAllowed(w.Days, prevDay) {
				return w, true
			}
		}
	}
	return Window{}, false
}

func dayAllowed(days []string, wd time.Weekday) bool {
	if len(days) == 0 {
		return true
	}
	for _, d := range days {
		if parsed, ok := dayMap[strings.ToLower(strings.TrimSpace(d))]; ok && parsed == wd {
			return true
		}
	}
	return false
}

// ParseCompactWindows parses comma-separated "HH:MM-HH:MM" windows for env configuration.
func ParseCompactWindows(spec string) ([]Window, error) {
	var out []Window
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.Split(item, "-")
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid window %q (expected HH:MM-HH:MM)", item)
		}
		start, end := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
		if _, err := parseHHMM(start); err != nil {
			return nil, err
		}
		if _, err := parseHHMM(end); err != nil {
			return nil, err
		}
		out = append(out, Window{Start: start, End: end})
	}
	return out, nil
}
