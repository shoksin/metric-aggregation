package app

import "context"

type RunSetting string

const (
	SettingRoute       RunSetting = "route"
	SettingScenario    RunSetting = "scenario"
	SettingEnvironment RunSetting = "environment"
	SettingRate        RunSetting = "rate"
	SettingDuration    RunSetting = "duration"
	SettingWarmup      RunSetting = "warmup"
)

type RunComparison struct {
	Baseline         Run
	Candidate        Run
	Differences      []RunSetting
	BaselineProfile  RunProfile
	CandidateProfile RunProfile
}

func (c RunComparison) Comparable() bool {
	return len(c.Differences) == 0 && c.Baseline.Status == RunComplete && c.Candidate.Status == RunComplete
}

type P95Change struct {
	MinMS, MaxMS int64
}

func (c RunComparison) P95Change() (P95Change, bool) {
	before, after := c.BaselineProfile.Summary.P95, c.CandidateProfile.Summary.P95
	if !c.Comparable() || before == nil || after == nil {
		return P95Change{}, false
	}
	return P95Change{MinMS: after.LowerMS - before.UpperMS, MaxMS: after.UpperMS - before.LowerMS}, true
}

func (r *RunRegistry) Compare(ctx context.Context, baselineID, candidateID string) (RunComparison, error) {
	if baselineID == candidateID || !uuidV4Pattern.MatchString(baselineID) || !uuidV4Pattern.MatchString(candidateID) {
		return RunComparison{}, ErrInvalidRequest
	}
	baseline, err := r.Get(ctx, baselineID)
	if err != nil {
		return RunComparison{}, err
	}
	candidate, err := r.Get(ctx, candidateID)
	if err != nil {
		return RunComparison{}, err
	}
	c := RunComparison{
		Baseline: baseline, Candidate: candidate, Differences: compareSettings(baseline.Spec, candidate.Spec),
	}
	if !c.Comparable() {
		return c, nil
	}
	c.BaselineProfile, err = r.Profile(ctx, baselineID)
	if err != nil {
		return RunComparison{}, err
	}
	c.CandidateProfile, err = r.Profile(ctx, candidateID)
	if err != nil {
		return RunComparison{}, err
	}
	return c, nil
}

func compareSettings(a, b RunSpec) []RunSetting {
	var differences []RunSetting
	for _, setting := range []struct {
		field     RunSetting
		different bool
	}{
		{SettingRoute, a.Route != b.Route},
		{SettingScenario, a.Scenario != b.Scenario},
		{SettingEnvironment, a.Environment != b.Environment},
		{SettingRate, a.Rate != b.Rate},
		{SettingDuration, a.DurationSeconds != b.DurationSeconds},
		{SettingWarmup, a.WarmupSeconds != b.WarmupSeconds},
	} {
		if setting.different {
			differences = append(differences, setting.field)
		}
	}
	return differences
}
