import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api } from '../lib/api'
import type { ActiveRun, ClusterState, HistoryRun, Presets, RunEvent, RunType } from '../types'

const emptyCluster: ClusterState = {
  connected: false,
  checked_at: '',
  alive_count: 0,
  total_cpus: 0,
  required_nodes: 2,
  nodes: [],
  message: 'Connecting to the dashboard service',
}

export function useDashboard() {
  const [cluster, setCluster] = useState<ClusterState>(emptyCluster)
  const [active, setActive] = useState<ActiveRun | null>(null)
  const [history, setHistory] = useState<HistoryRun[]>([])
  const [presets, setPresets] = useState<Presets | null>(null)
  const [selectedType, setSelectedType] = useState<RunType>('recovery')
  const [settings, setSettings] = useState<Record<string, number | number[]>>({})
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const eventSource = useRef<EventSource | null>(null)

  const refresh = useCallback(async () => {
    try {
      const [clusterResult, runsResult] = await Promise.all([api.cluster(), api.runs()])
      setCluster(clusterResult)
      setActive(runsResult.active)
      setHistory(runsResult.history)
      setError(null)
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : 'Dashboard service unavailable')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void api.presets().then((value) => {
      setPresets(value)
      setSettings(value.recovery)
    }).catch((requestError) => setError(String(requestError)))
    void refresh()
    const timer = window.setInterval(() => void refresh(), 3_000)
    return () => window.clearInterval(timer)
  }, [refresh])

  useEffect(() => {
    eventSource.current?.close()
    if (!active?.id) return
    const source = new EventSource(`/api/runs/${active.id}/events`)
    let refreshTimer: number | undefined
    const scheduleRefresh = () => {
      window.clearTimeout(refreshTimer)
      refreshTimer = window.setTimeout(() => void refresh(), 180)
    }
    eventSource.current = source
    source.onmessage = scheduleRefresh
    const eventNames = [
      'run_started', 'dataset_ready', 'iteration_completed', 'failure_phase_ready',
      'cluster_snapshot', 'worker_lost', 'tasks_retrying', 'task_retrying',
      'benchmark_measurement', 'pass', 'expected_failure', 'run_completed', 'run_failed', 'run_aborted',
    ]
    eventNames.forEach((name) => source.addEventListener(name, scheduleRefresh))
    source.onerror = () => {
      source.close()
      void refresh()
    }
    return () => {
      window.clearTimeout(refreshTimer)
      source.close()
    }
  }, [active?.id, refresh])

  const selectType = useCallback((type: RunType) => {
    setSelectedType(type)
    if (presets) setSettings(presets[type])
  }, [presets])

  const start = useCallback(async () => {
    setError(null)
    try {
      const run = await api.start(selectedType, settings)
      setActive(run)
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : 'Could not start experiment')
    }
  }, [selectedType, settings])

  const abort = useCallback(async () => {
    if (!active) return
    try {
      await api.abort(active.id)
      await refresh()
    } catch (requestError) {
      setError(requestError instanceof Error ? requestError.message : 'Could not abort experiment')
    }
  }, [active, refresh])

  const relevantHistory = useMemo(
    () => history.filter((item) => item.run_type === selectedType || (selectedType === 'healthy' && item.run_type === 'verification')),
    [history, selectedType],
  )

  const latestEvents: RunEvent[] = active?.run_type === selectedType ? active.events ?? [] : []

  return {
    cluster, active, history, relevantHistory, presets, selectedType, settings,
    setSettings, selectType, start, abort, error, loading, latestEvents, refresh,
  }
}
