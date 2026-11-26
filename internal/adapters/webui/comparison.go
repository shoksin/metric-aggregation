package webui

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/domain"
)

type minuteRow struct {
	Minute              int64
	Baseline, Candidate *app.WindowProfile
}

type comparisonPage struct {
	app.RunComparison
	Issues  []string
	Rows    []minuteRow
	Chart   string
	Notice  string
	Change  string
	Verdict string
	Tone    string
}

func buildComparison(c app.RunComparison) *comparisonPage {
	view := &comparisonPage{RunComparison: c}
	if !c.Comparable() {
		view.Issues = comparisonIssues(c)
		return view
	}

	view.Rows = alignWindows(c.BaselineProfile.Windows, c.CandidateProfile.Windows)
	view.Chart = chartData(view.Rows)
	before, after := c.BaselineProfile.Summary, c.CandidateProfile.Summary
	var missing []string
	if before.P95 == nil || after.P95 == nil {
		missing = append(missing, "Для сравнения p95 обеим версиям нужны гистограммы по всем замерам.")
	}
	if before.ErrorRate == nil || after.ErrorRate == nil {
		missing = append(missing, "Доля ошибок доступна, когда статусы известны для всех замеров.")
	}
	view.Notice = strings.Join(missing, " ")
	if change, ok := c.P95Change(); ok {
		view.Change = formatRange(change.MinMS, change.MaxMS, signed)
		switch {
		case change.MinMS > 0:
			view.Verdict, view.Tone = "Новая версия медленнее", "slower"
		case change.MaxMS < 0:
			view.Verdict, view.Tone = "Новая версия быстрее", "faster"
		case change.MinMS == 0 && change.MaxMS == 0:
			view.Verdict = "p95 совпадает"
		default:
			view.Verdict = "Диапазон разницы включает ноль"
		}
	}
	return view
}

func comparisonIssues(c app.RunComparison) []string {
	var issues []string
	for _, item := range []struct {
		run  app.Run
		name string
	}{{c.Baseline, "Базовый прогон"}, {c.Candidate, "Новый прогон"}} {
		switch item.run.Status {
		case app.RunRunning:
			issues = append(issues, item.name+" ещё выполняется.")
		case app.RunIncomplete:
			detail := "число или сумма измерений расходятся с отчётом генератора"
			if result := item.run.Result; result != nil {
				if result.DroppedIterations > 0 {
					detail = fmt.Sprintf("генератор пропустил итерации (%d)", result.DroppedIterations)
				} else if result.ExpectedSamples == 0 {
					detail = "в отчёте генератора отсутствуют замеры"
				}
			}
			issues = append(issues, item.name+" неполный: "+detail+".")
		}
	}
	if len(c.Differences) > 0 {
		names := map[app.RunSetting]string{
			app.SettingRoute: "маршрут", app.SettingScenario: "сценарий",
			app.SettingEnvironment: "окружение", app.SettingRate: "частота запросов",
			app.SettingDuration: "длительность", app.SettingWarmup: "прогрев",
		}
		fields := make([]string, 0, len(c.Differences))
		for _, field := range c.Differences {
			fields = append(fields, names[field])
		}
		issues = append(issues, "Различаются параметры прогонов — "+strings.Join(fields, ", ")+".")
	}
	return issues
}

func includeSelection(history []app.Run, c app.RunComparison) []app.Run {
	options := slices.Clone(history)
	for _, run := range []app.Run{c.Baseline, c.Candidate} {
		if !slices.ContainsFunc(options, func(item app.Run) bool { return item.ID == run.ID }) {
			options = append(options, run)
		}
	}
	return options
}

func alignWindows(baseline, candidate []app.WindowProfile) []minuteRow {
	rows := make(map[int64]minuteRow, len(baseline)+len(candidate))
	for _, series := range []struct {
		windows  []app.WindowProfile
		baseline bool
	}{{baseline, true}, {candidate, false}} {
		for i := range series.windows {
			window := &series.windows[i]
			minute := int64(window.Start.Sub(series.windows[0].Start) / time.Minute)
			row := rows[minute]
			row.Minute = minute
			if series.baseline {
				row.Baseline = window
			} else {
				row.Candidate = window
			}
			rows[minute] = row
		}
	}
	merged := make([]minuteRow, 0, len(rows))
	for _, row := range rows {
		merged = append(merged, row)
	}
	slices.SortFunc(merged, func(a, b minuteRow) int { return int(a.Minute - b.Minute) })
	return merged
}

func chartData(rows []minuteRow) string {
	type point struct {
		Minute    int64                `json:"minute"`
		Baseline  *domain.LatencyRange `json:"baseline"`
		Candidate *domain.LatencyRange `json:"candidate"`
	}
	points := make([]point, 0, len(rows))
	available := false
	for _, row := range rows {
		p := point{Minute: row.Minute}
		if row.Baseline != nil {
			p.Baseline = row.Baseline.P95
		}
		if row.Candidate != nil {
			p.Candidate = row.Candidate.P95
		}
		available = available || p.Baseline != nil || p.Candidate != nil
		points = append(points, p)
	}
	if !available {
		return ""
	}
	// A slice of fixed numeric fields has no marshal error.
	data, _ := json.Marshal(points)
	return string(data)
}

func statusLabel(status app.RunStatus) string {
	switch status {
	case app.RunComplete:
		return "Завершён"
	case app.RunIncomplete:
		return "Неполный"
	default:
		return "Выполняется"
	}
}

func runOption(run app.Run) string {
	return fmt.Sprintf("%s · %s · %s · %s", run.Spec.Revision, run.Spec.Route,
		run.CreatedAt.UTC().Format("02.01 15:04:05"), statusLabel(run.Status))
}

func scenarioLabel(name string) string {
	if hash, ok := strings.CutPrefix(name, "single-get@"); ok && len(hash) == 64 {
		return "single-get · " + hash[:8]
	}
	return name
}

func p95Label(r *domain.LatencyRange) string {
	if r == nil {
		return "—"
	}
	return formatRange(r.LowerMS, r.UpperMS, func(ms int64) string { return strconv.FormatInt(ms, 10) })
}

func formatRange(low, high int64, format func(int64) string) string {
	if low == high {
		return format(low) + " мс"
	}
	return format(low) + "…" + format(high) + " мс"
}

func signed(value int64) string {
	switch {
	case value < 0:
		return "−" + strconv.FormatInt(-value, 10)
	case value > 0:
		return "+" + strconv.FormatInt(value, 10)
	default:
		return "0"
	}
}

func errorRateLabel(rate *float64) string {
	if rate == nil {
		return "—"
	}
	text := strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.2f", *rate*100), "0"), ".")
	return strings.Replace(text, ".", ",", 1) + "%"
}

func windowP95Label(window *app.WindowProfile) string {
	if window == nil {
		return "—"
	}
	return p95Label(window.P95)
}

func windowErrorRateLabel(window *app.WindowProfile) string {
	if window == nil {
		return "—"
	}
	return errorRateLabel(window.ErrorRate)
}
