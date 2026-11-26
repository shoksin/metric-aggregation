const number = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 });

export function renderComparison(report) {
  const { baseline, candidate, route, rate, duration } = report;
  const max = Math.max(baseline.p95Ms, candidate.p95Ms, 1);
  const complete = baseline.dropped === 0 && candidate.dropped === 0;
  const percent = (run) => number.format(100 * run.errorRate) + '%';
  const milliseconds = (value) => number.format(value) + ' мс';
  const range = (lower, upper, format) => lower === upper ? format(lower) : format(lower) + ' … ' + format(upper);
  const p95 = (run) => run.statistics.summary.p95;
  const signed = (value) => (value > 0 ? '+' : '') + milliseconds(value);
  const delta = range(p95(candidate).lower_ms - p95(baseline).upper_ms,
    p95(candidate).upper_ms - p95(baseline).lower_ms, signed);
  const bar = (name, run, style) => `<div class="bar-row"><span>${name}</span>
    <div class="track"><div class="bar ${style}" style="width:${100 * run.p95Ms / max}%"></div></div>
    <strong>${range(p95(run).lower_ms, p95(run).upper_ms, milliseconds)}</strong></div>`;

  // The route comes from the constrained v1 series key and the rest are computed numbers.
  return `<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Сравнение производительности API</title>
<style>
  :root { color-scheme: light; font-family: system-ui, sans-serif; color: #172535; background: #eff3f7; }
  * { box-sizing: border-box; }
  body { margin: 0; padding: clamp(1rem, 5vw, 4rem); }
  main { max-width: 58rem; margin: auto; }
  header { border-bottom: 1px solid #cad5e1; margin-bottom: 1.5rem; padding-bottom: 1.25rem; }
  h1 { font-size: clamp(1.7rem, 5vw, 2.7rem); margin: 0 0 .5rem; letter-spacing: -.025em; }
  h2 { font-size: 1.15rem; margin: 0 0 1rem; }
  p { margin: .55rem 0; line-height: 1.55; }
  code { font-size: 1em; }
  .muted { color: #465c74; }
  .card { padding: clamp(1rem, 3vw, 1.6rem); background: #fff; border: 1px solid #d4dee8; border-radius: .8rem; margin-bottom: 1rem; }
  .bar-row { display: grid; grid-template-columns: 4rem 1fr 7.5rem; gap: .7rem; align-items: center; margin: .8rem 0; font-size: .9rem; }
  .bar-row strong { text-align: right; }
  .track { background: #e8eef4; border-radius: .3rem; overflow: hidden; }
  .bar { background: #19679c; height: .8rem; }
  .bar.candidate { background: #ae4c23; }
  table { border-collapse: collapse; width: 100%; font-size: .93rem; font-variant-numeric: tabular-nums; }
  th, td { padding: .7rem .25rem; border-bottom: 1px solid #e4eaf0; text-align: right; }
  th:first-child { text-align: left; }
  tbody th { font-weight: 500; }
  .warning { color: #813719; font-weight: 650; }
</style></head><body><main>
<header><h1>Сравнение производительности API</h1>
<p><code>GET ${route}</code> · ${number.format(rate)} запросов/с · ${number.format(duration)} с на версию</p></header>
<section class="card" aria-labelledby="latency"><h2 id="latency">Задержка p95</h2>
${bar('Базовая', baseline, '')}${bar('Новая', candidate, 'candidate')}
<p class="muted">${complete ? 'Разница новой версии: ' + delta :
    'Генератор пропустил часть итераций. Тест стоит повторить с достаточным числом виртуальных пользователей.'}</p>
</section>
<section class="card" aria-labelledby="stats"><h2 id="stats">Итоги прогонов</h2>
<table><thead><tr><th scope="col">Показатель</th><th scope="col">Базовая</th><th scope="col">Новая</th></tr></thead>
<tbody>
<tr><th scope="row">Замеры в PostgreSQL</th><td>${number.format(baseline.count)}</td><td>${number.format(candidate.count)}</td></tr>
<tr><th scope="row">Средняя задержка</th><td>${milliseconds(baseline.averageMs)}</td><td>${milliseconds(candidate.averageMs)}</td></tr>
<tr><th scope="row">Неуспешные запросы</th><td>${percent(baseline)}</td><td>${percent(candidate)}</td></tr>
<tr${complete ? '' : ' class="warning"'}><th scope="row">Пропущенные итерации k6</th><td>${number.format(baseline.dropped)}</td><td>${number.format(candidate.dropped)}</td></tr>
</tbody></table>
<p class="muted">Сервис рассчитывает диапазон p95 по гистограмме. Количество, сумма, диапазон p95 и доля ошибок проверены по исходным данным k6.</p>
${baseline.duplicateVerified && candidate.duplicateVerified ? '<p>Повтор пакета проверен в обоих прогонах.</p>' : ''}
</section></main></body></html>`;
}
