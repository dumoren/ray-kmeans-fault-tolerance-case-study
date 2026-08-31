import { useState } from 'react'
import { AlertTriangle, X } from 'lucide-react'
import { Drawers } from './components/Drawers'
import { Header } from './components/Header'
import { Inspector } from './components/Inspector'
import { Sidebar } from './components/Sidebar'
import { Timeline } from './components/Timeline'
import { Topology } from './components/Topology'
import { useDashboard } from './hooks/useDashboard'
import './styles.css'

function App() {
  const dashboard = useDashboard()
  const [settingsOpen, setSettingsOpen] = useState(false)
  const visibleRun = dashboard.active?.run_type === dashboard.selectedType ? dashboard.active : null

  return (
    <div className="app-shell">
      <Header cluster={dashboard.cluster} />
      {dashboard.error && (
        <div className="error-toast" role="alert">
          <AlertTriangle />
          <span>{dashboard.error}</span>
          <button onClick={() => void dashboard.refresh()} aria-label="Retry connection"><X /></button>
        </div>
      )}
      <main className="workspace" aria-busy={dashboard.loading}>
        <Sidebar
          selected={dashboard.selectedType}
          active={dashboard.active}
          cluster={dashboard.cluster}
          onSelect={dashboard.selectType}
          onStart={() => void dashboard.start()}
          onAbort={() => void dashboard.abort()}
        />
        <Topology
          cluster={dashboard.cluster}
          selected={dashboard.selectedType}
          active={visibleRun}
          events={dashboard.latestEvents}
        />
        <Inspector
          active={visibleRun}
          history={dashboard.relevantHistory}
          selected={dashboard.selectedType}
        />
        <div className="lower-workspace">
          <Timeline selected={dashboard.selectedType} active={visibleRun} events={dashboard.latestEvents} />
          <Drawers
            active={visibleRun}
            selected={dashboard.selectedType}
            settings={dashboard.settings}
            onSettings={dashboard.setSettings}
            settingsOpen={settingsOpen}
            onSettingsOpen={setSettingsOpen}
          />
        </div>
      </main>
    </div>
  )
}

export default App
