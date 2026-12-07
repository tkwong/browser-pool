globalThis.WebSocket = class extends EventTarget {
  constructor(url) {
    super()
    this.url = url.replace(/^ws:/, 'http:')
    this.closed = false
    if (process.env.CDP_FIXTURE_NEVER_OPEN !== '1') {
      queueMicrotask(() => this.dispatchEvent(new Event('open')))
    }
  }

  send(data) {
    const message = JSON.parse(data)
    fetch(this.url, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: data,
    }).then(response => response.json()).then(result => {
      if (result.disconnect) {
        this.close()
        return
      }
      if (!this.closed) this.dispatchEvent(new MessageEvent('message', {
        data: JSON.stringify({ id: message.id, ...result }),
      }))
    }).catch(() => this.dispatchEvent(new Event('error')))
  }

  close() {
    this.closed = true
    this.dispatchEvent(new Event('close'))
  }
}
