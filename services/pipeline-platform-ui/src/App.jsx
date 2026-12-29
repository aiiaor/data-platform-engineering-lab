import React, { useEffect, useRef, useState } from 'react'
import { api } from './api'
import { Icon } from './icons'
import { buildPipelinePayload, buildTransformationPayload, initialForm } from './pipelineForm'
import { ConfirmDialog } from './controls'
import { mergePipelineCatalog } from './pipelineCatalog'

const NAV = [
  { hash: '#overview', icon: 'grid', label: 'Overview' },
  { hash: '#pipelines', icon: 'flow', label: 'Pipelines' },
  { hash: '#resources', icon: 'layers', label: 'Connections & Models' },
]

function useRemote(path) {
  const [state, setState] = useState({ loading: true, data: null, error: '' })
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    setState({ loading: true, data: null, error: '' })
    api(path, { signal: controller.signal })
      .then(data => setState({ loading: false, data, error: '' }))
      .catch(error => { if (!controller.signal.aborted) setState({ loading: false, data: null, error: error.message }) })
    return () => controller.abort()
  }, [path, attempt])
  return { ...state, retry: () => setAttempt(n => n + 1) }
}

function ButtonLink({ href, icon, children, className = 'button primary' }) {
  return <a className={className} href={href}>{icon && <Icon name={icon} size={17}/>}<span>{children}</span></a>
}

function Notice({ children, tone = 'info' }) {
  return <div className={`notice ${tone}`} role={tone === 'error' ? 'alert' : undefined}><Icon name="alert" size={18}/><span>{children}</span></div>
}

function FetchState({ state, children, empty, emptyMessage = 'Nothing to show yet.' }) {
  if (state.loading) return <div className="empty-state"><span className="spinner"/> Loading…</div>
  if (state.error) return <div className="load-error" role="alert"><div><strong>Unable to load</strong><p>{state.error}</p></div><button className="button secondary small" onClick={state.retry}><Icon name="refresh" size={15}/> Retry</button></div>
  if (empty) return <div className="empty-state">{emptyMessage}</div>
  return children
}

function Shell({ route, children }) {
  const active = route.startsWith('#pipeline/') || route.startsWith('#edit/') || route === '#create' ? '#pipelines' : route
  return <div className="shell">
    <aside className="sidebar">
      <a href="#overview" className="brand"><span className="brand-mark"><Icon name="flow" size={21}/></span><span>Soft serve</span></a>
      <div className="workspace-label">WORKSPACE</div>
      <nav aria-label="Main navigation">{NAV.map(item => <a key={item.hash} href={item.hash} className={`nav-link ${active === item.hash ? 'active' : ''}`} aria-current={active === item.hash ? 'page' : undefined}><Icon name={item.icon}/><span>{item.label}</span></a>)}</nav>
      <div className="sidebar-footer"><span className="environment-dot"/><div><strong>Data platform</strong><small>Workspace</small></div></div>
    </aside>
    <main className="main">{children}</main>
  </div>
}

function PageHeader({ eyebrow, title, description, action }) {
  return <header className="page-header"><div><div className="eyebrow">{eyebrow}</div><h1>{title}</h1><p>{description}</p></div>{action}</header>
}

function Metric({ icon, label, value, note, tone }) {
  return <div className="metric"><div className={`metric-icon ${tone || ''}`}><Icon name={icon} size={23}/></div><div><div className="metric-label">{label}</div><div className="metric-value">{value}</div><div className="metric-note">{note}</div></div></div>
}

function formatDate(value) {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? '—' : new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short' }).format(date)
}

function RunStatus({ state }) {
  if (!state) return <span className="muted-dash">—</span>
  const safe = ['success', 'failed', 'running', 'queued'].includes(state) ? state : 'other'
  return <span className={`status-pill ${safe}`}>{state.charAt(0).toUpperCase() + state.slice(1)}</span>
}

function PipelineRow({ item, managed = true }) {
  const name = item.pipeline.name
  const base = `/${managed ? 'pipelines' : 'transformations'}/${encodeURIComponent(name)}`
  const activity = useRemote(`${base}/activity`)
  const [confirm, setConfirm] = useState(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const run = activity.data?.runs?.[0]
  const execute = async () => {
    setBusy(true); setError('')
    try {
      await api(confirm === 'run' ? `${base}/runs` : `${base}/pause`, { method: confirm === 'run' ? 'POST' : 'PATCH', ...(confirm !== 'run' ? { body: JSON.stringify({ is_paused: !activity.data.is_paused }) } : {}) })
      setConfirm(null); activity.retry()
    } catch (err) { setError(err.message); setConfirm(null) }
    finally { setBusy(false) }
  }
  const isPaused = activity.data?.is_paused
  return <tr><td>{managed ? <a className="pipeline-link" href={`#pipeline/${encodeURIComponent(name)}`}><span className="table-icon"><Icon name="flow" size={17}/></span><span><strong>{name}</strong><small>Soft serve pipeline</small></span></a> : <div className="pipeline-link"><span className="table-icon"><Icon name="layers" size={17}/></span><span><strong>{name}</strong><small>Airflow transformation DAG</small></span></div>}</td><td><span className="cell-main">{managed ? (item.source?.connection_id || 'dbt transformation') : 'Managed in Airflow'}</span><small>{managed ? `${item.destination.connection_id} · ${item.destination.table || item.model?.name}` : 'Configuration in Airflow'}</small></td><td>{activity.loading ? 'Loading…' : activity.error ? 'Unavailable' : formatDate(run?.start_date)}</td><td>{activity.loading ? '—' : activity.error ? 'Unavailable' : <RunStatus state={run?.state}/>}</td><td>{activity.loading ? '—' : activity.error ? 'Unavailable' : <span className={`status-pill ${isPaused ? 'paused' : 'active'}`}>{isPaused ? 'Paused' : 'Active'}</span>}</td><td className="align-right"><div className="row-actions"><button className="button secondary small" disabled={!activity.data || busy || isPaused} onClick={() => setConfirm('run')} aria-label={`Run ${name}`}>Run</button><button className="button secondary small" disabled={!activity.data || busy} onClick={() => setConfirm('pause')} aria-label={`${isPaused ? 'Resume' : 'Pause'} ${name}`}>{isPaused ? 'Resume' : 'Pause'}</button>{managed && <a className="icon-link" href={`#pipeline/${encodeURIComponent(name)}`} aria-label={`View ${name}`}><Icon name="arrow" size={17}/></a>}</div>{error && <small className="action-error" role="alert">{error}</small>}{confirm && <ConfirmDialog title={confirm === 'run' ? `Run ${name}?` : `${isPaused ? 'Resume' : 'Pause'} ${name}?`} message={confirm === 'run' ? 'This starts a new manual execution and may write data to the destination.' : isPaused ? 'Airflow can schedule this pipeline again.' : 'This pauses scheduling. Existing runs are not stopped.'} confirmLabel={confirm === 'run' ? 'Run pipeline' : isPaused ? 'Resume pipeline' : 'Pause pipeline'} busy={busy} onClose={() => setConfirm(null)} onConfirm={execute}/>}</td></tr>
}

function PipelineTable({ state, transformations, showSearch = true }) {
  const [query, setQuery] = useState('')
  const all = mergePipelineCatalog(state.data?.pipelines || [], transformations?.data?.transformations || [])
  const filtered = all.filter(row => row.item.pipeline.name.toLowerCase().includes(query.toLowerCase()))
  const loading = state.loading || Boolean(transformations?.loading)
  const hasError = Boolean(state.error || transformations?.error)
  return <section className="panel table-panel"><div className="section-heading"><div><span className="section-kicker">YOUR WORKSPACE</span><h2>All pipelines <span className="heading-count">{loading ? '…' : `${all.length}${hasError ? '+' : ''}`}</span></h2><p>{transformations ? 'Soft serve pipelines and transformation DAGs from Airflow.' : 'Browse the pipelines defined in your workspace.'}</p></div>{showSearch && <label className="search"><Icon name="search" size={18}/><span className="sr-only">Search pipelines</span><input value={query} onChange={e => setQuery(e.target.value)} placeholder="Search pipelines"/></label>}</div>
    {state.error && <div className="load-error" role="alert"><span>Couldn’t load Soft serve pipelines.</span><button className="button secondary small" onClick={state.retry}>Retry</button></div>}
    {transformations?.error && <div className="load-error" role="alert"><span>Couldn’t load Airflow transformation DAGs.</span><button className="button secondary small" onClick={transformations.retry}>Retry</button></div>}
    {filtered.length ? <div className="table-scroll"><table><thead><tr><th>PIPELINE</th><th>CONNECTIONS</th><th>LAST RUN</th><th>RUN STATUS</th><th>PIPELINE STATUS</th><th><span className="sr-only">Details</span></th></tr></thead><tbody>{filtered.map(row => <PipelineRow key={`${row.managed ? 'pipeline' : 'airflow'}:${row.item.pipeline.name}`} item={row.item} managed={row.managed}/>)}</tbody></table></div> : loading ? <div className="empty-state"><span className="spinner"/> Loading…</div> : hasError ? null : <div className="empty-state">{query ? `No pipelines match “${query}”.` : 'No pipelines found. Create a pipeline to get started.'}</div>}
    {loading && all.length > 0 && <div className="panel-foot"><span className="spinner"/> Loading remaining pipelines…</div>}
    <div className="panel-foot"><Icon name="clock" size={15}/> Pipeline status controls scheduling; run status describes the latest execution.{transformations && ' Airflow DAGs are edited in Airflow.'}</div>
  </section>
}

function Overview({ pipelines, sources, destinations }) {
  return <><PageHeader eyebrow="YOUR WORKSPACE" title="Good to see you." description="Your data platform, all in one place." action={<ButtonLink href="#create" icon="plus">Create pipeline</ButtonLink>}/>
    <div className="metrics"><Metric icon="flow" label="Pipelines" value={pipelines.loading ? '…' : pipelines.error ? '—' : pipelines.data?.pipelines.length ?? '—'} note="Pipeline definitions"/><Metric icon="cloud" label="Sources" value={sources.loading ? '…' : sources.error ? '—' : sources.data?.sources.length ?? '—'} note="Available connections" tone="blue"/><Metric icon="database" label="Destinations" value={destinations.loading ? '…' : destinations.error ? '—' : destinations.data?.destinations.length ?? '—'} note="Available connections" tone="purple"/></div>
    {(sources.error || destinations.error) && <Notice tone="error">Some connection counts are unavailable. Visit Connections &amp; Models to retry.</Notice>}
    <PipelineTable state={pipelines}/>
    <div className="bottom-note"><span className="tiny-accent"/> BUILT FOR THE WAY YOUR DATA MOVES <span>·</span> Your workspace at a glance.</div>
  </>
}

function Pipelines({ pipelines, transformations }) {
  return <><PageHeader eyebrow="YOUR WORKSPACE" title="Pipelines" description="Explore the pipelines in your workspace." action={<ButtonLink href="#create" icon="plus">Create pipeline</ButtonLink>}/><PipelineTable state={pipelines} transformations={transformations}/></>
}

function Detail({ pipelines, name }) {
  const pipeline = pipelines.data?.pipelines.find(item => item.pipeline.name === name)
  const activity = useRemote(`/pipelines/${encodeURIComponent(name)}/activity`)
  const [confirm, setConfirm] = useState(null)
  const [busy, setBusy] = useState(false)
  const [feedback, setFeedback] = useState(null)
  const isPaused = activity.data?.is_paused
  const execute = async () => {
    setBusy(true); setFeedback(null)
    const base = `/pipelines/${encodeURIComponent(name)}`
    const options = {}
    let path
    if (confirm.kind === 'run') { path = `${base}/runs`; options.method = 'POST' }
    if (confirm.kind === 'pause') { path = `${base}/pause`; options.method = 'PATCH'; options.body = JSON.stringify({ is_paused: !isPaused }) }
    if (confirm.kind === 'stop') { path = `${base}/runs/${encodeURIComponent(confirm.runId)}/stop`; options.method = 'POST' }
    if (confirm.kind === 'delete') { path = `${base}/deletion-requests`; options.method = 'POST' }
    try {
      const result = await api(path, options)
      const message = confirm.kind === 'run' ? 'Manual run requested.' : confirm.kind === 'pause' ? `Pipeline ${result.is_paused ? 'paused' : 'resumed'}.` : confirm.kind === 'stop' ? 'Stop requested. Airflow may take time to stop active tasks.' : 'Deletion is awaiting pull request review.'
      setFeedback({ type: 'success', message, url: result.pull_request_url })
      setConfirm(null); activity.retry()
    } catch (err) { setFeedback({ type: 'error', message: err.message }); setConfirm(null) }
    finally { setBusy(false) }
  }
  const safeUrl = (() => { try { const url = new URL(feedback?.url); return url.protocol === 'https:' && url.hostname === 'github.com' ? url.href : null } catch { return null } })()
  const dialogs = {
    run: { title: `Run ${name}?`, message: 'This starts a manual execution and may write data to the destination.', confirmLabel: 'Run pipeline' },
    pause: { title: `${isPaused ? 'Resume' : 'Pause'} ${name}?`, message: isPaused ? 'Airflow can schedule this pipeline again.' : 'This pauses scheduling. Existing runs are not stopped.', confirmLabel: isPaused ? 'Resume pipeline' : 'Pause pipeline' },
    stop: { title: 'Stop this run?', message: 'Airflow will mark the run as failed and attempt to stop active tasks.', detail: 'The run may finish before the request is processed. External jobs or triggered DAGs may continue, and completed writes will not be rolled back.', confirmLabel: 'Request stop', danger: true },
    delete: { title: `Request deletion of ${name}?`, message: pipeline?.model ? 'This opens a pull request to remove the pipeline configuration and dbt model.' : 'This opens a pull request to remove the pipeline configuration.', detail: pipeline?.model ? 'Check downstream dependencies before merging. The pipeline remains until the PR is merged and synced; running tasks and existing data are not deleted.' : 'The pipeline remains until the PR is merged and synced. Running tasks and existing data are not deleted.', confirmLabel: 'Create deletion PR', danger: true },
  }
  return <><a className="back-link" href="#pipelines"><Icon name="back" size={17}/> All pipelines</a><PageHeader eyebrow="PIPELINE DETAILS" title={name} description={pipeline?.pipeline?.description || 'Pipeline configuration and run history.'} action={<div className="header-actions">{pipeline && <a className="button secondary" href={`#edit/${encodeURIComponent(name)}`}>Edit</a>}{pipeline && <><button className="button secondary" disabled={!activity.data || busy} onClick={() => setConfirm({ kind: 'pause' })}>{isPaused ? 'Resume' : 'Pause'}</button><button className="button primary" disabled={!activity.data || isPaused || busy} onClick={() => setConfirm({ kind: 'run' })}>Run now</button><button className="button danger-outline" disabled={busy} onClick={() => setConfirm({ kind: 'delete' })}>Delete</button></>}</div>}/>
    <FetchState state={pipelines} empty={!pipeline} emptyMessage="This pipeline is not in the current catalog.">
      {pipeline && <>{feedback && <Notice tone={feedback.type}>{feedback.message} {safeUrl && <a href={safeUrl} target="_blank" rel="noreferrer">View pull request ↗</a>}</Notice>}<div className="detail-grid"><DetailCard icon="cloud" label="SOURCE" value={pipeline.source?.connection_id || 'PostgreSQL'} sub={pipeline.source?.endpoint || 'Existing tables'}/><DetailCard icon="database" label="DESTINATION" value={pipeline.destination.connection_id} sub={pipeline.destination.table || `analytics.${pipeline.model?.name}`}/><DetailCard icon="layers" label="TRANSFORMATION DAG" value={pipeline.model?.name || (pipeline.transformation?.enabled ? pipeline.transformation.dag_id : 'Not enabled')} sub={pipeline.model ? 'dbt model' : pipeline.transformation?.enabled ? 'After data is loaded' : 'Ingestion only'}/><DetailCard icon="clock" label="SCHEDULE" value="Manual" sub="Run on demand"/></div>
      <section className="panel history"><div className="section-heading"><div><span className="section-kicker">ACTIVITY</span><h2>Run history</h2><p>Up to 20 recent executions of this pipeline.</p></div>{activity.data && <span className={`status-pill ${isPaused ? 'paused' : 'active'}`}>{isPaused ? 'Paused' : 'Active'}</span>}</div><FetchState state={activity} empty={!activity.data?.runs?.length} emptyMessage="No runs found for this pipeline."><div className="table-scroll"><table><thead><tr><th>RUN</th><th>TRIGGER</th><th>STARTED</th><th>FINISHED</th><th>STATUS</th><th>ACTIONS</th></tr></thead><tbody>{(activity.data?.runs || []).map(run => <tr key={run.dag_run_id}><td className="run-id">{run.dag_run_id}</td><td>{run.run_type || '—'}</td><td>{formatDate(run.start_date)}</td><td>{formatDate(run.end_date)}</td><td><RunStatus state={run.state}/></td><td>{['running', 'queued'].includes(run.state) ? <button className="button secondary small" disabled={busy} onClick={() => setConfirm({ kind: 'stop', runId: run.dag_run_id })}>Stop run</button> : '—'}</td></tr>)}</tbody></table></div></FetchState></section>
      <Notice>Pausing does not stop active runs. Deletion is reviewed through Git and does not delete data.</Notice>{confirm && <ConfirmDialog {...dialogs[confirm.kind]} busy={busy} onClose={() => setConfirm(null)} onConfirm={execute}/>}</>}
    </FetchState></>
}

function EditPipeline({ name, sources, transformations }) {
  const [snapshot, setSnapshot] = useState(null)
  const [form, setForm] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [feedback, setFeedback] = useState(null)
  const [busy, setBusy] = useState(false)
  useEffect(() => {
    setFeedback(null)
    const controller = new AbortController()
    setLoading(true); setError(''); setSnapshot(null); setForm(null)
    api(`/pipelines/${encodeURIComponent(name)}/edit`, { signal: controller.signal })
      .then(data => {
        const config = data.config
        const dbt = config.pipeline.type === 'dbt'
        setSnapshot(data)
        setForm(dbt ? { description: config.pipeline.description || '', mode: config.model.write_mode, keys: (config.model.unique_key || []).join(', '), sql: data.sql } : { source: config.source.connection_id, endpoint: config.source.endpoint, recordsField: (config.source.records_path || [])[0] || '', enabled: config.transformation.enabled, dagId: config.transformation.dag_id || '' })
      })
      .catch(err => { if (!controller.signal.aborted) setError(err.message) })
      .finally(() => { if (!controller.signal.aborted) setLoading(false) })
    return () => controller.abort()
  }, [name])
  const update = (key, value) => { setForm(old => ({ ...old, [key]: value })); setFeedback(null) }
  const submit = async event => {
    event.preventDefault()
    const dbt = snapshot.config.pipeline.type === 'dbt'
    const keys = dbt ? form.keys.split(',').map(x => x.trim()).filter(Boolean) : []
    if (dbt && form.mode === 'upsert' && !keys.length) { setFeedback({ type: 'error', message: 'Enter at least one unique key column.' }); return }
    const payload = dbt
      ? { revision: snapshot.revision, description: form.description, write_mode: form.mode, ...(form.mode === 'upsert' ? { unique_key: keys } : {}), sql: form.sql }
      : { revision: snapshot.revision, source: { type: 'api', connection_id: form.source, endpoint: form.endpoint.trim(), records_path: form.recordsField.trim() ? [form.recordsField.trim()] : [] }, transformation: form.enabled === snapshot.config.transformation.enabled && (!form.enabled || form.dagId === snapshot.config.transformation.dag_id) ? snapshot.config.transformation : form.enabled ? { enabled: true, dag_id: form.dagId } : { enabled: false } }
    setBusy(true); setFeedback(null)
    try { const result = await api(`/pipelines/${encodeURIComponent(name)}/edit-requests`, { method: 'POST', body: JSON.stringify(payload) }); setFeedback({ type: 'success', message: 'Your changes are awaiting pull request review.', url: result.pull_request_url }) }
    catch (err) { setFeedback({ type: 'error', message: err.message }) }
    finally { setBusy(false) }
  }
  const safeUrl = (() => { try { const url = new URL(feedback?.url); return url.protocol === 'https:' && url.hostname === 'github.com' ? url.href : null } catch { return null } })()
  const config = snapshot?.config
  const dbt = config?.pipeline?.type === 'dbt'
  return <><a className="back-link" href={`#pipeline/${encodeURIComponent(name)}`}><Icon name="back" size={17}/> Pipeline details</a><PageHeader eyebrow="EDIT PIPELINE" title={name} description="Submit changes for review. The destination remains locked."/>
    {loading ? <div className="empty-state"><span className="spinner"/> Loading…</div> : error ? <Notice tone="error">{error}</Notice> : form && <form className="create-form" onSubmit={submit}>
      <FormSection number="01" title="Destination" description="The existing destination cannot be changed."><div className="form-grid two"><Field label="Connection"><input value={config.destination.connection_id} readOnly/></Field><Field label={dbt ? 'Output' : 'Table'}><input value={dbt ? `analytics.${config.model.name}` : config.destination.table} readOnly/></Field></div>{!dbt && <small>Write mode, column mappings and destination settings are also locked.</small>}</FormSection>
      {dbt ? <><FormSection number="02" title="Pipeline details" description="Edit the description. The DAG name and manual schedule stay the same."><Field label="Description"><input maxLength="500" value={form.description} onChange={e => update('description', e.target.value)}/></Field></FormSection><FormSection number="03" title="Write mode" description="Choose how dbt materializes the result."><Field label="Write mode"><select value={form.mode} onChange={e => update('mode', e.target.value)}><option value="table">Rebuild table</option><option value="view">View</option><option value="append">Incremental append</option><option value="upsert">Incremental upsert</option></select></Field>{form.mode === 'upsert' && <Field label="Unique key columns" required hint="Comma-separated output columns."><input required value={form.keys} onChange={e => update('keys', e.target.value)}/></Field>}{['append', 'upsert'].includes(form.mode) && <Notice>Incremental queries must select rows for later runs. Upsert keys must be unique and non-null.</Notice>}</FormSection><FormSection number="04" title="SQL / dbt model" description="Edit the query and dbt expressions."><Field label="Query" required><textarea className="sql-editor" rows="12" required value={form.sql} onChange={e => update('sql', e.target.value)}/></Field></FormSection></> : <><FormSection number="02" title="Source" description="Change the API connection or data extraction settings."><div className="form-grid two"><Field label="Connection" required><select required value={form.source} onChange={e => update('source', e.target.value)}><option value="">{sources.loading ? 'Loading sources…' : 'Select a source'}</option>{!(sources.data?.sources || []).some(x => x.connection_id === form.source) && <option value={form.source}>{form.source}</option>}{(sources.data?.sources || []).map(x => <option key={x.connection_id} value={x.connection_id}>{x.connection_id}</option>)}</select></Field><Field label="API endpoint" required><input required pattern="/(?!/).*" value={form.endpoint} onChange={e => update('endpoint', e.target.value)}/></Field></div><Field label="Records field" hint="Optional top-level JSON key."><input value={form.recordsField} onChange={e => update('recordsField', e.target.value)}/></Field>{sources.error && <Notice tone="error">Couldn’t load source connections. <button type="button" className="inline-button" onClick={sources.retry}>Retry</button></Notice>}</FormSection><FormSection number="03" title="Transformation" description="Choose whether to trigger another DAG after loading."><label className="toggle-label"><input type="checkbox" checked={form.enabled} onChange={e => update('enabled', e.target.checked)}/><span>Trigger a transformation DAG</span></label>{form.enabled && <Field label="DAG to trigger" required><select required value={form.dagId} onChange={e => update('dagId', e.target.value)}><option value="">Select a transformation DAG</option>{form.dagId && !(transformations.data?.transformations || []).some(x => x.dag_id === form.dagId) && <option value={form.dagId}>{form.dagId}</option>}{(transformations.data?.transformations || []).map(x => <option key={x.dag_id} value={x.dag_id}>{x.dag_id}</option>)}</select></Field>}{form.enabled && transformations.error && <Notice tone="error">Couldn’t load transformation DAGs. <button type="button" className="inline-button" onClick={transformations.retry}>Retry</button></Notice>}</FormSection></>}
      {feedback && <Notice tone={feedback.type}>{feedback.message} {safeUrl && <a href={safeUrl} target="_blank" rel="noreferrer">View pull request ↗</a>}</Notice>}
      <div className="form-actions"><a href={`#pipeline/${encodeURIComponent(name)}`} className="button secondary">Cancel</a><button className="button primary" disabled={busy || feedback?.type === 'success'}>{busy ? 'Submitting…' : 'Create edit pull request'} <Icon name="arrow" size={16}/></button></div>
    </form>}</>
}

function DetailCard({ icon, label, value, sub }) {
  return <div className="detail-card"><span className="detail-icon"><Icon name={icon} size={20}/></span><span><small>{label}</small><strong>{value}</strong><em>{sub}</em></span></div>
}

function ResourceSection({ title, description, state, items, render, icon, emptyMessage }) {
  return <section className="panel resource-panel"><div className="resource-header"><div className="resource-icon"><Icon name={icon} size={20}/></div><div><h2>{title}</h2><p>{description}</p></div><span className="resource-count">{state.loading ? '…' : state.error ? '—' : items.length}</span></div><FetchState state={state} empty={!items.length} emptyMessage={emptyMessage}>{items.map(render)}</FetchState></section>
}

function Resources({ sources, destinations, transformations, models }) {
  const [search, setSearch] = useState('')
  const includes = text => text.toLowerCase().includes(search.toLowerCase())
  const connections = [...(sources.data?.sources || []).map(x => ({ ...x, role: 'Source' })), ...(destinations.data?.destinations || []).map(x => ({ ...x, role: 'Destination' }))]
  const connectionState = { loading: sources.loading || destinations.loading, error: sources.error || destinations.error, retry: () => { sources.retry(); destinations.retry() } }
  const matchedConnections = connections.filter(x => includes(x.connection_id) || includes(x.role) || includes(x.type))
  const dags = (transformations.data?.transformations || []).filter(x => includes(x.dag_id))
  const modelNames = (models.data?.models || []).filter(includes)
  return <><PageHeader eyebrow="YOUR WORKSPACE" title="Connections & models" description="The building blocks available for your pipelines."/><label className="search resource-search"><Icon name="search" size={18}/><span className="sr-only">Search resources</span><input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search connections, DAGs, or models"/></label>
    <div className="resource-stack"><ResourceSection title="Connections" description="Choose a source and destination when creating a pipeline." icon="database" state={connectionState} items={matchedConnections} emptyMessage={search ? 'No connections match your search.' : 'No connections available.'} render={(item) => <div className="resource-row" key={`${item.role}-${item.connection_id}`}><span className="row-name">{item.connection_id}</span><span className={`tag ${item.role === 'Source' ? 'teal' : 'blue'}`}>{item.role}</span><span className="row-type">{item.type === 'api' ? 'HTTP API' : 'PostgreSQL'}</span></div>}/>
    <div className="resource-columns"><ResourceSection title="Transformation DAGs" description="Select a DAG to trigger after loading data." icon="flow" state={transformations} items={dags} emptyMessage={search ? 'No DAGs match your search.' : 'No transformation DAGs are available.'} render={(item) => <div className="resource-row simple" key={item.dag_id}><span className="row-name">{item.dag_id}</span><span className="tag teal">Airflow DAG</span></div>}/><ResourceSection title="dbt models" description="Models may be used by transformation DAGs." icon="layers" state={models} items={modelNames} emptyMessage={search ? 'No models match your search.' : 'No dbt models are available.'} render={(item) => <div className="resource-row simple" key={item}><span className="row-name">{item}</span><span className="tag purple">dbt model</span></div>}/></div></div>
    <p className="resource-caption"><Icon name="alert" size={15}/> Connection details and credentials are managed in Airflow.</p></>
}

function Field({ label, hint, required, children }) {
  return <label className="field"><span>{label}{required && <span className="required"> *</span>}</span>{children}{hint && <small>{hint}</small>}</label>
}

function FormSection({ number, title, description, children }) {
  return <section className="panel form-section"><div className="form-heading"><span className="step-number">{number}</span><div><h2>{title}</h2><p>{description}</p></div></div><div className="form-body">{children}</div></section>
}

function CreatePipeline({ sources, destinations, transformations }) {
  const [form, setForm] = useState(initialForm)
  const draftVersion = useRef(0)
  const [preview, setPreview] = useState(null)
  const [feedback, setFeedback] = useState(null)
  const [busy, setBusy] = useState('')
  const update = values => { draftVersion.current += 1; setForm(old => ({ ...old, ...values })); setPreview(null); setFeedback(null) }
  const fieldChange = (index, key, value) => { const columns = form.columns.map((column, i) => i === index ? { ...column, [key]: value } : column); const oldName = form.columns[index].destination; const uniqueKeys = key === 'destination' ? form.uniqueKeys.filter(item => item !== oldName) : form.uniqueKeys; update({ columns, uniqueKeys }) }
  const previewForm = async event => {
    event.preventDefault()
    if (form.writeMode === 'upsert' && !form.uniqueKeys.length) { setFeedback({ type: 'error', message: 'Select at least one unique key for upsert.' }); return }
    const version = draftVersion.current
    const payload = buildPipelinePayload(form)
    setBusy('preview'); setFeedback(null); setPreview(null)
    try { const result = await api('/pipelines/preview', { method: 'POST', body: JSON.stringify(payload) }); if (draftVersion.current === version) setPreview({ yaml: result.yaml, payload }); else setFeedback({ type: 'error', message: 'The form changed while the preview was loading. Preview it again.' }) }
    catch (error) { if (draftVersion.current === version) setFeedback({ type: 'error', message: error.message }) }
    finally { setBusy('') }
  }
  const submit = async () => {
    if (!preview) return
    const submitted = preview.payload
    setBusy('submit'); setFeedback(null)
    try { const result = await api('/pipelines', { method: 'POST', body: JSON.stringify(submitted) }); setFeedback({ type: 'success', message: `Pipeline ${submitted.pipeline.name} is awaiting review.`, url: result.pull_request_url }); }
    catch (error) { setFeedback({ type: 'error', message: error.message }) }
    finally { setBusy('') }
  }
  const safeUrl = (() => { try { const url = new URL(feedback?.url); return url.protocol === 'https:' && url.hostname === 'github.com' ? url.href : null } catch { return null } })()
  return <><a className="back-link" href="#pipelines"><Icon name="back" size={17}/> All pipelines</a><PageHeader eyebrow="NEW PIPELINE" title="Create pipeline" description="Move data from a source to a destination."/>
    <div className="create-layout"><form className="create-form" onSubmit={previewForm}>
      <FormSection number="01" title="Pipeline details" description="Give your pipeline a clear, recognizable name."><div className="form-grid two"><Field label="Pipeline name" hint="Letters, numbers, underscores, or hyphens." required><input required pattern="(?:[A-Za-z0-9_]|-)+" maxLength="250" placeholder="e.g. orders_pipeline" value={form.name} onChange={e => update({ name: e.target.value })}/></Field><Field label="Schedule" hint="Manual is currently available."><select value="manual" disabled><option value="manual">Manual</option></select></Field></div></FormSection>
      <FormSection number="02" title="Source" description="Choose where your data comes from."><div className="form-grid two"><Field label="Connection" required><select required value={form.source} onChange={e => update({ source: e.target.value })}><option value="">{sources.loading ? 'Loading sources…' : 'Select a source'}</option>{(sources.data?.sources || []).map(x => <option key={x.connection_id} value={x.connection_id}>{x.connection_id}</option>)}</select></Field><Field label="API endpoint" hint="Relative path beginning with /." required><input required pattern="/(?!/).*" placeholder="/orders" value={form.endpoint} onChange={e => update({ endpoint: e.target.value })}/></Field></div><div className="form-grid two"><Field label="Records field" hint="Optional top-level JSON key, for example orders."><input placeholder="Leave empty for a root array" value={form.recordsField} onChange={e => update({ recordsField: e.target.value })}/></Field></div>{sources.error && <Notice tone="error">Couldn’t load source connections. <button type="button" className="inline-button" onClick={sources.retry}>Retry</button></Notice>}</FormSection>
      <FormSection number="03" title="Destination" description="Choose where the data should land."><div className="form-grid three"><Field label="Connection" required><select required value={form.destination} onChange={e => update({ destination: e.target.value })}><option value="">{destinations.loading ? 'Loading destinations…' : 'Select a destination'}</option>{(destinations.data?.destinations || []).map(x => <option key={x.connection_id} value={x.connection_id}>{x.connection_id}</option>)}</select></Field><Field label="Table" required><input required pattern="[a-z_][a-z0-9_]*" placeholder="raw_orders" value={form.table} onChange={e => update({ table: e.target.value })}/></Field><Field label="Write mode" required><select value={form.writeMode} onChange={e => update({ writeMode: e.target.value, uniqueKeys: [] })}><option value="append">Append</option><option value="upsert">Upsert</option></select></Field></div>{destinations.error && <Notice tone="error">Couldn’t load destinations. <button type="button" className="inline-button" onClick={destinations.retry}>Retry</button></Notice>}
        <div className="mapping-heading"><div><strong>Column mapping</strong><p>Map each source field to a destination column.</p></div></div><div className="mapping-labels"><span>Source field</span><span>Destination column</span><span/></div>{form.columns.map((column, index) => <div className="mapping-row" key={index}><input aria-label={`Source field ${index + 1}`} required placeholder="e.g. order_id" value={column.source} onChange={e => fieldChange(index, 'source', e.target.value)}/><input aria-label={`Destination column ${index + 1}`} required pattern="[a-z_][a-z0-9_]*" placeholder="e.g. order_id" value={column.destination} onChange={e => fieldChange(index, 'destination', e.target.value)}/><button type="button" className="remove-button" disabled={form.columns.length === 1} aria-label={`Remove mapping ${index + 1}`} onClick={() => update({ columns: form.columns.filter((_, i) => i !== index), uniqueKeys: form.uniqueKeys.filter(key => key !== column.destination) })}><Icon name="trash" size={17}/></button></div>)}<button type="button" className="text-button" onClick={() => update({ columns: [...form.columns, { source: '', destination: '' }] })}><Icon name="plus" size={17}/> Add mapping</button>
        {form.writeMode === 'upsert' && <><fieldset className="key-field"><legend>Unique key <span className="required">*</span></legend><p>Select the mapped destination columns that uniquely identify a record.</p><div className="check-list">{form.columns.filter(c => c.destination.trim()).map((column, index) => <label key={`${column.destination}-${index}`}><input type="checkbox" checked={form.uniqueKeys.includes(column.destination)} onChange={e => update({ uniqueKeys: e.target.checked ? [...form.uniqueKeys, column.destination] : form.uniqueKeys.filter(x => x !== column.destination) })}/> {column.destination}</label>)}{!form.columns.some(c => c.destination.trim()) && <small>Add a destination column first.</small>}</div></fieldset><div className="form-grid two optional-field"><Field label="Updated-at column" hint="Optional unmapped column to update when a record changes."><input pattern="[a-z_][a-z0-9_]*" placeholder="e.g. loaded_at" value={form.updatedAtColumn} onChange={e => update({ updatedAtColumn: e.target.value })}/></Field></div></>}
      </FormSection>
      <FormSection number="04" title="Transformation" description="Optionally trigger an Airflow DAG after loading."><label className="toggle-label"><input type="checkbox" checked={form.transformation} onChange={e => update({ transformation: e.target.checked, dagId: '' })}/><span>Trigger a transformation DAG</span></label>{form.transformation && <div className="form-grid two"><Field label="DAG to trigger" required><select required value={form.dagId} onChange={e => update({ dagId: e.target.value })}><option value="">{transformations.loading ? 'Loading DAGs…' : 'Select a transformation DAG'}</option>{(transformations.data?.transformations || []).map(x => <option key={x.dag_id} value={x.dag_id}>{x.dag_id}</option>)}</select></Field></div>}{form.transformation && transformations.error && <Notice tone="error">Couldn’t load transformation DAGs. <button type="button" className="inline-button" onClick={transformations.retry}>Retry</button></Notice>}</FormSection>
      {feedback && <Notice tone={feedback.type === 'error' ? 'error' : 'success'}>{feedback.message} {safeUrl && <a href={safeUrl} target="_blank" rel="noreferrer">View pull request ↗</a>}</Notice>}
      {preview && <section className="panel preview-panel"><div className="preview-heading"><div><span className="section-kicker">READY TO REVIEW</span><h2>Configuration preview</h2></div><span className="tag teal"><Icon name="check" size={14}/> Valid format</span></div><p>Review the generated configuration before submitting.</p><pre><code>{preview.yaml}</code></pre><small>Connection and DAG availability are checked on submission.</small></section>}
      <div className="form-actions"><a href="#pipelines" className="button secondary">Cancel</a><button className="button secondary" type="submit" disabled={!!busy}>{busy === 'preview' ? 'Preparing…' : 'Preview configuration'}</button><button className="button primary" type="button" onClick={submit} disabled={!preview || !!busy || feedback?.type === 'success'}>{busy === 'submit' ? 'Submitting…' : 'Create pull request'} <Icon name="arrow" size={16}/></button></div>
    </form><aside className="summary panel"><span className="section-kicker">PIPELINE OVERVIEW</span><h2>Your data flow</h2><p>A quick look at the path your data will take.</p><div className="flow-summary"><SummaryStep icon="cloud" label="SOURCE" value={form.source || 'Choose a source'} detail={form.endpoint || 'API endpoint'}/><div className="flow-line"/><SummaryStep icon="database" label="DESTINATION" value={form.destination || 'Choose a destination'} detail={form.table || 'Target table'}/>{form.transformation && <><div className="flow-line"/><SummaryStep icon="layers" label="TRANSFORMATION DAG" value={form.dagId || 'Choose a DAG'} detail="Runs after loading"/></>}</div><div className="summary-note"><Icon name="file" size={18}/><span>A pull request will be created for review.</span></div></aside></div>
  </>
}

function TransformationForm({ destinations }) {
  const [form, setForm] = useState({ name: '', description: '', destination: '', model: '', mode: 'table', keys: '', sql: '' })
  const [busy, setBusy] = useState(false)
  const [feedback, setFeedback] = useState(null)
  const update = (key, value) => { setForm(old => ({ ...old, [key]: value })); setFeedback(null) }
  const submit = async event => {
    event.preventDefault()
    const uniqueKeys = form.keys.split(',').map(key => key.trim()).filter(Boolean)
    if (form.mode === 'upsert' && !uniqueKeys.length) { setFeedback({ type: 'error', message: 'Enter at least one unique key column.' }); return }
    const payload = buildTransformationPayload(form)
    setBusy(true); setFeedback(null)
    try { const result = await api('/transformation-pipelines', { method: 'POST', body: JSON.stringify(payload) }); setFeedback({ type: 'success', message: `Pipeline ${payload.pipeline.name} is awaiting review.`, url: result.pull_request_url }) }
    catch (error) { setFeedback({ type: 'error', message: error.message }) }
    finally { setBusy(false) }
  }
  const safeUrl = (() => { try { const url = new URL(feedback?.url); return url.protocol === 'https:' && url.hostname === 'github.com' ? url.href : null } catch { return null } })()
  return <form className="create-form" onSubmit={submit}>
    <FormSection number="01" title="Pipeline details" description="Create a separate Airflow DAG for this transformation."><div className="form-grid two"><Field label="Pipeline name" required><input required pattern="(?:[A-Za-z0-9_]|-)+" maxLength="250" value={form.name} onChange={e => update('name', e.target.value)} placeholder="daily_restaurant_sales"/></Field><Field label="Schedule"><select disabled value="manual"><option value="manual">Manual</option></select></Field></div><Field label="Description" hint="Optional, shown in pipeline details."><input maxLength="500" value={form.description} onChange={e => update('description', e.target.value)}/></Field></FormSection>
    <FormSection number="02" title="Destination" description="Choose the PostgreSQL connection managed in Airflow."><div className="form-grid three"><Field label="Connection" required><select required value={form.destination} onChange={e => update('destination', e.target.value)}><option value="">{destinations.loading ? 'Loading destinations…' : 'Select a destination'}</option>{(destinations.data?.destinations || []).map(x => <option key={x.connection_id} value={x.connection_id}>{x.connection_id}</option>)}</select></Field><Field label="Output schema" hint="The dbt runtime target schema."><input value="analytics" readOnly/></Field><Field label="Output name" required hint="Lowercase letters, numbers, underscores."><input required pattern="[a-z_][a-z0-9_]*" maxLength="63" value={form.model} onChange={e => update('model', e.target.value)} placeholder="restaurant_sales"/></Field></div>{destinations.error && <Notice tone="error">Couldn’t load destinations. <button type="button" className="inline-button" onClick={destinations.retry}>Retry</button></Notice>}</FormSection>
    <FormSection number="03" title="Write mode" description="Choose how dbt materializes the result."><Field label="Write mode"><select value={form.mode} onChange={e => update('mode', e.target.value)}><option value="table">Rebuild table</option><option value="view">View</option><option value="append">Incremental append</option><option value="upsert">Incremental upsert</option></select></Field><Notice>dbt may replace or change an existing relation with the selected output name. Check the destination before submitting.</Notice>{form.mode === 'upsert' && <Field label="Unique key columns" required hint="Comma-separated output columns, for example order_id, restaurant."><input required value={form.keys} onChange={e => update('keys', e.target.value)} placeholder="order_id"/></Field>}{['append', 'upsert'].includes(form.mode) && <Notice>Incremental queries must select the rows to process on later runs. Append can duplicate rows; upsert keys must be unique and non-null.</Notice>}</FormSection>
    <FormSection number="04" title="SQL / dbt model" description="Write a SELECT query. dbt expressions such as ref(), source(), and is_incremental() are supported."><Field label="Query" required><textarea required rows="12" className="sql-editor" value={form.sql} onChange={e => update('sql', e.target.value)} placeholder={'SELECT *\nFROM public.raw_orders'}/></Field><small>The platform adds the write-mode configuration to the generated dbt model.</small></FormSection>
    {feedback && <Notice tone={feedback.type}>{feedback.message} {safeUrl && <a href={safeUrl} target="_blank" rel="noreferrer">View pull request ↗</a>}</Notice>}
    <div className="form-actions"><a href="#pipelines" className="button secondary">Cancel</a><button className="button primary" disabled={busy || feedback?.type === 'success'}>{busy ? 'Creating…' : 'Create pull request'} <Icon name="arrow" size={16}/></button></div>
  </form>
}

function CreatePipelinePage(props) {
  const [template, setTemplate] = useState('ingest')
  return <><div className="template-choice"><label className="field"><span>Pipeline template</span><select value={template} onChange={e => setTemplate(e.target.value)}><option value="ingest">Import from API</option><option value="dbt">Transform existing data</option></select></label></div>{template === 'ingest' ? <CreatePipeline {...props}/> : <><a className="back-link" href="#pipelines"><Icon name="back" size={17}/> All pipelines</a><PageHeader eyebrow="NEW PIPELINE" title="Transform existing data" description="Create a dbt model and Airflow DAG through a pull request."/><TransformationForm destinations={props.destinations}/></>}</>
}

function SummaryStep({ icon, label, value, detail }) {
  return <div className="summary-step"><span className="summary-icon"><Icon name={icon} size={20}/></span><span><small>{label}</small><strong>{value}</strong><em>{detail}</em></span></div>
}

export default function App() {
  const [route, setRoute] = useState(window.location.hash || '#overview')
  useEffect(() => { const update = () => setRoute(window.location.hash || '#overview'); window.addEventListener('hashchange', update); return () => window.removeEventListener('hashchange', update) }, [])
  const pipelines = useRemote('/pipelines')
  const sources = useRemote('/sources')
  const destinations = useRemote('/destinations')
  const transformations = useRemote('/transformations')
  const models = useRemote('/dbt/models')
  let content
  if (route === '#create') content = <CreatePipelinePage sources={sources} destinations={destinations} transformations={transformations}/>
  else if (route.startsWith('#edit/')) { let name; try { name = decodeURIComponent(route.slice('#edit/'.length)) } catch { name = '' }; content = <EditPipeline name={name} sources={sources} transformations={transformations}/> }
  else if (route.startsWith('#pipeline/')) { let name; try { name = decodeURIComponent(route.slice('#pipeline/'.length)) } catch { name = '' }; content = <Detail pipelines={pipelines} name={name}/> }
  else if (route === '#pipelines') content = <Pipelines pipelines={pipelines} transformations={transformations}/>
  else if (route === '#resources') content = <Resources sources={sources} destinations={destinations} transformations={transformations} models={models}/>
  else content = <Overview pipelines={pipelines} sources={sources} destinations={destinations}/>
  return <Shell route={route}>{content}</Shell>
}
