export class ApiError extends Error {
  constructor(message, status, fields = []) {
    super(message)
    this.status = status
    this.fields = fields
  }
}

export async function api(path, options = {}) {
  let response
  try {
    response = await fetch(`/api/v1${path}`, {
      ...options,
      headers: { ...(options.body ? { 'Content-Type': 'application/json' } : {}), ...options.headers },
    })
  } catch {
    throw new ApiError('Could not reach the platform API. Check the connection and try again.', 0)
  }
  let body
  try { body = await response.json() } catch { body = null }
  if (!response.ok) {
    const details = body?.detail
    const fields = Array.isArray(details) ? details : []
    const message = typeof details === 'string' ? details : fields.map((item) => item.message || item.msg).filter(Boolean).join(' ') || `Request failed (${response.status}).`
    throw new ApiError(message, response.status, fields)
  }
  return body
}
