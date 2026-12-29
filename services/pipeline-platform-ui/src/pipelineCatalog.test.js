import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mergePipelineCatalog } from './pipelineCatalog.js'

test('includes standalone Airflow transformations alongside managed pipelines', () => {
  const pipeline = { pipeline: { name: 'orders' }, destination: { connection_id: 'postgres' } }
  const rows = mergePipelineCatalog([pipeline], [{ dag_id: 'daily_dbt' }])
  assert.deepEqual(rows, [
    { item: pipeline, managed: true },
    { item: { pipeline: { name: 'daily_dbt' } }, managed: false },
  ])
})

test('does not duplicate DAGs that already have a Soft serve pipeline', () => {
  const pipeline = { pipeline: { name: 'daily_dbt', type: 'dbt' } }
  assert.deepEqual(mergePipelineCatalog([pipeline], [{ dag_id: 'daily_dbt' }, { dag_id: 'other' }, { dag_id: 'other' }]), [
    { item: pipeline, managed: true },
    { item: { pipeline: { name: 'other' } }, managed: false },
  ])
})
