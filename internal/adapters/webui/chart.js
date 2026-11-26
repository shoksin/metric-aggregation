const canvas = document.querySelector('canvas[data-chart]');
if (canvas) {
  const points = JSON.parse(canvas.dataset.chart);
  const ctx = canvas.getContext('2d');
  if (ctx) {
    const palette = getComputedStyle(canvas);
    const lines = [
      { key: 'baseline', color: palette.getPropertyValue('--baseline').trim(), dash: [] },
      { key: 'candidate', color: palette.getPropertyValue('--candidate').trim(), dash: [6, 4] },
    ];
    new ResizeObserver(() => drawChart(canvas, ctx, points, lines)).observe(canvas);
  }
}

const label = new Intl.NumberFormat('ru-RU');

function axisStep(maximum) {
  const step = maximum / 4;
  const order = 10 ** Math.floor(Math.log10(step));
  const multiple = [1, 2, 5, 10].find((value) => value * order >= step);
  return Math.max(1, multiple * order);
}

function drawChart(canvas, ctx, points, lines) {
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (width < 100 || height < 100) return;
  const ratio = Math.min(window.devicePixelRatio || 1, 2);
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  ctx.scale(ratio, ratio);
  ctx.font = '12px system-ui, sans-serif';

  let maxMS = 1;
  for (const point of points) {
    maxMS = Math.max(maxMS, point.baseline?.upper_ms ?? 0, point.candidate?.upper_ms ?? 0);
  }
  const lastMinute = points.at(-1).minute;
  const step = axisStep(maxMS);
  const ceiling = Math.ceil(maxMS / step) * step;
  const left = Math.max(42, ctx.measureText(label.format(ceiling)).width + 12);
  const right = width - 19;
  const top = 25;
  const bottom = height - 40;
  const y = (ms) => bottom - ((bottom - top) * ms / ceiling);
  const x = (minute) => lastMinute === 0
    ? (left + right) / 2
    : left + ((right - left) * minute / lastMinute);

  ctx.fillStyle = '#53637b';
  ctx.textBaseline = 'middle';
  ctx.textAlign = 'right';
  ctx.strokeStyle = '#e2ebf5';
  ctx.lineWidth = 1;
  for (let ms = 0; ms <= ceiling; ms += step) {
    const at = y(ms);
    ctx.beginPath();
    ctx.moveTo(left, at);
    ctx.lineTo(right, at);
    ctx.stroke();
    ctx.fillText(label.format(ms), left - 8, at);
  }
  ctx.textAlign = 'left';
  ctx.fillText('мс', left, 9);

  ctx.textAlign = 'center';
  const minuteStep = Math.max(1, Math.ceil(lastMinute / 5));
  for (let minute = 0; minute <= lastMinute; minute += minuteStep) {
    ctx.fillText(label.format(minute), x(minute), bottom + 13);
  }
  ctx.fillText('Минута', (left + right) / 2, bottom + 31);

  for (const { key, color, dash } of lines) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.setLineDash(dash);
    ctx.beginPath();
    let previous = -2;
    for (const point of points) {
      const value = point[key];
      if (!value) continue;
      const px = x(point.minute);
      const py = y(value.upper_ms);
      if (point.minute === previous + 1) ctx.lineTo(px, py);
      else ctx.moveTo(px, py);
      previous = point.minute;
    }
    ctx.stroke();
    ctx.setLineDash([]);

    ctx.fillStyle = color;
    for (const point of points) {
      const value = point[key];
      if (!value) continue;
      const px = x(point.minute);
      const upper = y(value.upper_ms);
      ctx.globalAlpha = .4;
      ctx.fillRect(px - 2, upper, 4, y(value.lower_ms) - upper);
      ctx.globalAlpha = 1;
      ctx.beginPath();
      ctx.arc(px, upper, 3.7, 0, 2 * Math.PI);
      ctx.fill();
    }
  }
}
