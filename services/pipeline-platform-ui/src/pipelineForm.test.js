import { test } from 'node:test'
import assert from 'node:assert/strict'
import { buildPipelinePayload, initialForm } from './pipelineForm.js'

test('append pipeline maps fields and omits unique keys and disabled DAG', () => {
  const form = { ...initialForm(), name: ' orders ', source: 'orders_api', endpoint: ' /orders ', destination: 'postgres', table: ' raw_orders ', columns: [{ source: ' id ', destination: ' order_id ' }] }
  const result = buildPipelinePayload(form)
  assert.deepEqual(result.pipeline, { name: 'orders', schedule: null })
  assert.deepEqual(result.source.records_path, [])
  assert.deepEqual(result.destination.columns, [{ name: 'order_id', source_field: 'id' }])
  assert.equal('unique_key' in result.destination, false)
  assert.deepEqual(result.transformation, { enabled: false })
})

test('upsert pipeline includes composite keys, records field, and transformation DAG', () => {
  const form = { ...initialForm(), recordsField: ' orders ', writeMode: 'upsert', uniqueKeys: [' order_id ', 'restaurant'], updatedAtColumn: ' loaded_at ', transformation: true, dagId: 'daily_order_summary_dbt' }
  const result = buildPipelinePayload(form)
  assert.deepEqual(result.source.records_path, ['orders'])
  assert.deepEqual(result.destination.unique_key, ['order_id', 'restaurant'])
  assert.equal(result.destination.updated_at_column, 'loaded_at')
  assert.deepEqual(result.transformation, { enabled: true, dag_id: 'daily_order_summary_dbt' })
})

test('transformation form keeps SQL and creates upsert keys', async () => {
  const { buildTransformationPayload } = await import('./pipelineForm.js')
  const result = buildTransformationPayload({ name: ' sales ', description: ' Daily ', destination: 'warehouse', model: ' sales_summary ', mode: 'upsert', keys: ' order_id, restaurant ', sql: "select * from {{ ref('orders') }}" })
  assert.deepEqual(result.model.unique_key, ['order_id', 'restaurant'])
  assert.equal(result.pipeline.type, 'dbt')
  assert.equal(result.destination.connection_id, 'warehouse')
  assert.equal(result.sql, "select * from {{ ref('orders') }}")
})
