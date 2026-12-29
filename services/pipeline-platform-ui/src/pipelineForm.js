export const initialForm = () => ({ name: '', source: '', endpoint: '', recordsField: '', destination: '', table: '', writeMode: 'append', columns: [{ source: '', destination: '' }], uniqueKeys: [], updatedAtColumn: '', transformation: false, dagId: '' })

export function buildPipelinePayload(form) {
  return {
    pipeline: { name: form.name.trim(), schedule: null },
    source: { type: 'api', connection_id: form.source, endpoint: form.endpoint.trim(), records_path: form.recordsField.trim() ? [form.recordsField.trim()] : [] },
    destination: {
      type: 'postgres', connection_id: form.destination, table: form.table.trim(), write_mode: form.writeMode,
      columns: form.columns.map(column => ({ name: column.destination.trim(), source_field: column.source.trim() })),
      ...(form.writeMode === 'upsert' ? { unique_key: form.uniqueKeys.map(key => key.trim()) } : {}),
      ...(form.writeMode === 'upsert' && form.updatedAtColumn.trim() ? { updated_at_column: form.updatedAtColumn.trim() } : {}),
    },
    transformation: form.transformation ? { enabled: true, dag_id: form.dagId } : { enabled: false },
  }
}

export function buildTransformationPayload(form) {
  const uniqueKeys = form.keys.split(',').map(key => key.trim()).filter(Boolean)
  return {
    pipeline: { name: form.name.trim(), type: 'dbt', schedule: null, ...(form.description.trim() ? { description: form.description.trim() } : {}) },
    destination: { type: 'postgres', connection_id: form.destination },
    model: { name: form.model.trim(), write_mode: form.mode, ...(form.mode === 'upsert' ? { unique_key: uniqueKeys } : {}) },
    sql: form.sql,
  }
}
