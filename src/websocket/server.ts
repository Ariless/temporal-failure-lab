import { WebSocketServer, WebSocket } from 'ws'
import { WebSocketMessage } from '../types.js'

let wss: WebSocketServer | null = null
const clients = new Set<WebSocket>()

export function createWsServer(port: number): WebSocketServer {
  wss = new WebSocketServer({ port })

  wss.on('connection', (ws) => {
    clients.add(ws)
    ws.on('close', () => clients.delete(ws))
  })

  return wss
}

export function broadcast(message: WebSocketMessage): void {
  const payload = JSON.stringify(message)
  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload)
    }
  }
}

export function closeWsServer(): Promise<void> {
  return new Promise(resolve => {
    clients.clear()
    wss?.close(() => resolve())
    wss = null
  })
}
