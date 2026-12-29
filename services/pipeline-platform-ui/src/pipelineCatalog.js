// A generated dbt pipeline can also appear in Airflow's transformation catalog.
// Prefer its Soft serve entry so it keeps its editing and deletion actions.
export function mergePipelineCatalog(pipelines, transformations) {
  const names = new Set(pipelines.map(item => item.pipeline.name))
  const rows = pipelines.map(item => ({ item, managed: true }))
  for (const dag of transformations) {
    if (names.has(dag.dag_id)) continue
    names.add(dag.dag_id)
    rows.push({ item: { pipeline: { name: dag.dag_id } }, managed: false })
  }
  return rows
}
