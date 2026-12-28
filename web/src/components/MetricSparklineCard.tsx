// Muah: Compact KPI card with inline SVG sparkline over bounded rolling history (Milestone 4)
interface MetricSparklineCardProps {
  label: string
  value: string
  unit?: string
  history: number[]
  strokeClass?: string
}

export default function MetricSparklineCard({
  label,
  value,
  unit,
  history,
  strokeClass = 'stroke-sky-400',
}: MetricSparklineCardProps) {
  const width = 160
  const height = 36
  const pad = 3

  let points = ''
  if (history.length > 0) {
    const min = Math.min(...history)
    const max = Math.max(...history)
    const span = max - min || 1
    points = history
      .map((val, idx) => {
        const x =
          history.length === 1
            ? width / 2
            : (idx / (history.length - 1)) * (width - pad * 2) + pad
        const y = height - pad - ((val - min) / span) * (height - pad * 2)
        return `${x.toFixed(1)},${y.toFixed(1)}`
      })
      .join(' ')
  }

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3.5">
      <div className="text-[11px] font-medium uppercase tracking-wide text-slate-400">
        {label}
      </div>
      <div className="mt-1 flex items-baseline gap-1.5">
        <span className="font-mono text-xl font-semibold text-slate-100">{value}</span>
        {unit && <span className="text-xs text-slate-500">{unit}</span>}
      </div>
      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="mt-2 h-9 w-full overflow-visible"
        aria-label={`${label} sparkline`}
      >
        {history.length === 0 ? (
          <line
            x1={pad}
            y1={height / 2}
            x2={width - pad}
            y2={height / 2}
            className="stroke-slate-700"
            strokeWidth={1.5}
            strokeDasharray="3 3"
          />
        ) : (
          <polyline
            fill="none"
            className={strokeClass}
            strokeWidth={2}
            strokeLinecap="round"
            strokeLinejoin="round"
            points={points}
          />
        )}
      </svg>
    </div>
  )
}
