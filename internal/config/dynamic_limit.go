package config

import (
	"fmt"
	"strings"
	"time"
)

type DynamicLimitConfig struct {
	Enabled      bool   `json:"enabled"`
	Duration     string `json:"duration"`
	TriggerTime  int    `json:"trigger_time"`
	TriggerSpeed int    `json:"trigger_speed"`
	Speed        int    `json:"speed"`
	Time         int    `json:"time"`
	WhiteUserIDs []int  `json:"white_user_ids"`
}

type DynamicLimitPolicy struct {
	Window, Hold           time.Duration
	TriggerMbps, LimitMbps int
	Exempt                 map[int]bool
	minutes                [1440]bool
}

var chinaStandardTime = time.FixedZone("UTC+8", 8*60*60)

func (p *DynamicLimitPolicy) ActiveAt(now time.Time) bool {
	local := now.In(chinaStandardTime)
	return p.minutes[local.Hour()*60+local.Minute()]
}

// PeriodEnd joins adjacent windows, including those spanning local midnight.
// A zero time means that the policy runs all day.
func (p *DynamicLimitPolicy) PeriodEnd(now time.Time) time.Time {
	start := now.Truncate(time.Minute)
	for i := 1; i <= len(p.minutes); i++ {
		next := start.Add(time.Duration(i) * time.Minute)
		if !p.ActiveAt(next) {
			return next
		}
	}
	return time.Time{}
}

func (c *DynamicLimitConfig) Policy() (*DynamicLimitPolicy, error) {
	if c == nil || !c.Enabled {
		return nil, nil
	}
	// Only omitted (zero) values take the defaults.
	window, trigger, limit, hold := c.TriggerTime, c.TriggerSpeed, c.Speed, c.Time
	if window == 0 {
		window = 60
	}
	if trigger == 0 {
		trigger = 100
	}
	if limit == 0 {
		limit = 30
	}
	if hold == 0 {
		hold = 600
	}
	if window < 1 || window > 86400 || hold < 1 || hold > 31*86400 || trigger < 1 || limit < 1 || limit >= trigger || limit > int(^uint(0)>>1)/125000 {
		return nil, fmt.Errorf("node.dynamic_limit: invalid observation interval, duration or speed (require 0 < speed < trigger_speed)")
	}
	p := &DynamicLimitPolicy{Window: time.Duration(window) * time.Second, Hold: time.Duration(hold) * time.Second, TriggerMbps: trigger, LimitMbps: limit, Exempt: make(map[int]bool)}
	for _, id := range c.WhiteUserIDs {
		if id <= 0 {
			return nil, fmt.Errorf("node.dynamic_limit.white_user_ids must contain positive user IDs")
		}
		p.Exempt[id] = true
	}
	periods := strings.TrimSpace(c.Duration)
	if periods == "" {
		periods = "00:00-24:00"
	}
	for _, period := range strings.Split(periods, ",") {
		a, b, ok := strings.Cut(strings.TrimSpace(period), "-")
		start, e1 := parseMinute(strings.TrimSpace(a))
		end, e2 := parseMinute(strings.TrimSpace(b))
		if !ok || e1 != nil || e2 != nil || end <= start {
			return nil, fmt.Errorf("node.dynamic_limit.duration: invalid period %q", period)
		}
		for i := start; i < end; i++ {
			p.minutes[i] = true
		}
	}
	return p, nil
}

func parseMinute(value string) (int, error) {
	if value == "24:00" {
		return 1440, nil
	}
	t, err := time.Parse("15:04", value)
	return t.Hour()*60 + t.Minute(), err
}
