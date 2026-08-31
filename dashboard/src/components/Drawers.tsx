import { ChevronDown, FileText, Settings, TriangleAlert } from 'lucide-react'
import type { ActiveRun, RunType } from '../types'

interface DrawersProps {
  active: ActiveRun | null
  selected: RunType
  settings: Record<string, number | number[]>
  onSettings: (settings: Record<string, number | number[]>) => void
  settingsOpen: boolean
  onSettingsOpen: (open: boolean) => void
}

export function Drawers({ active, selected, settings, onSettings, settingsOpen, onSettingsOpen }: DrawersProps) {
  const warnings = active?.events?.filter((event) => event.type === 'warning').length ?? 0
  return (
    <section className="drawers">
      <details className="drawer">
        <summary>
          <FileText />
          <span>Raw Ray logs</span>
          {warnings > 0 && <em><TriangleAlert /> {warnings} warnings</em>}
          <ChevronDown className="drawer-chevron" />
        </summary>
        <pre>{active?.logs?.length ? active.logs.join('\n') : 'Raw Ray diagnostics will appear here during an experiment.'}</pre>
      </details>
      <details className="drawer" open={settingsOpen} onToggle={(event) => onSettingsOpen(event.currentTarget.open)}>
        <summary>
          <Settings />
          <span>Advanced settings</span>
          <code>Safe preset: {selected.replace('-', ' ')}</code>
          <ChevronDown className="drawer-chevron" />
        </summary>
        <SettingsForm selected={selected} settings={settings} onSettings={onSettings} />
      </details>
    </section>
  )
}

function SettingsForm({ selected, settings, onSettings }: { selected: RunType; settings: Record<string, number | number[]>; onSettings: (value: Record<string, number | number[]>) => void }) {
  const fields = selected === 'benchmark'
    ? ['sizes', 'clusters', 'shards', 'iterations', 'warmups', 'repetitions', 'timeout']
    : selected === 'healthy'
      ? ['points', 'clusters', 'shards', 'iterations', 'max_retries', 'timeout']
      : ['points', 'clusters', 'shards', 'iterations', 'failure_iteration', 'failure_delay', 'max_retries', 'timeout']

  function update(key: string, raw: string) {
    const value = key === 'sizes'
      ? raw.split(',').map((item) => Number(item.trim())).filter(Number.isFinite)
      : Number(raw)
    onSettings({ ...settings, [key]: value })
  }

  return (
    <div className="settings-grid">
      {fields.map((key) => (
        <label key={key}>
          <span>{key.replaceAll('_', ' ')}</span>
          <input
            value={Array.isArray(settings[key]) ? settings[key].join(', ') : settings[key] ?? ''}
            onChange={(event) => update(key, event.target.value)}
            disabled={selected === 'retries-disabled' && key === 'max_retries'}
            inputMode="numeric"
          />
        </label>
      ))}
    </div>
  )
}

