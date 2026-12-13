import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { request } from '@/api/client'
import { PageHeader } from '@/components/layout/PageHeader'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogTitle } from '@/components/ui/dialog'

type Machine = {
  name: string
  status: string
  enabled: boolean
  runs: number | null
  queued: number | null
  cap: number | null
  held_accounts: number | null
  so_version: string
  status_age_s: number | null
}
type Status = { machines: Machine[]; strategy: string; relay: string }
type Invite = { ticket: { code: string; link: string; expires: number }; matrix: string[] }

function InviteDialog({ close }: { close: () => void }) {
  const [invite, setInvite] = useState<Invite>()
  const [failed, setFailed] = useState(false)
  const [pending, setPending] = useState(false)
  async function issue() {
    setPending(true)
    try {
      const result = await request<Invite>('/machines/invite', { method: 'POST', body: {} })
      setInvite(result)
    } catch {
      setFailed(true)
    } finally {
      setPending(false)
    }
  }
  useEffect(() => {
    if (!invite) return
    const timer = setTimeout(close, Math.max(0, invite.ticket.expires * 1000 - Date.now()))
    return () => clearTimeout(timer)
  }, [invite, close])
  return (
    <Dialog open onOpenChange={(open) => { if (!open) close() }}>
      <DialogContent>
        <DialogTitle>Add machine</DialogTitle>
        <DialogDescription>Joining grants operator access across this mesh. Share the invitation privately.</DialogDescription>
        {failed && <p role="alert">Could not create an invitation.</p>}
        {invite ? (
          <>
            <strong>LAN code {invite.ticket.code}</strong>
            <svg role="img" aria-label="Join link QR code" className="mx-auto w-72 bg-white" shapeRendering="crispEdges"
              viewBox={[-4, -4, invite.matrix.length + 8, invite.matrix.length + 8].join(' ')}>
              {invite.matrix.map((line, y) => <path key={y} fill="black"
                d={Array.from(line, (cell, x) => cell === '1' ? 'M' + x + ' ' + y + 'h1v1h-1z' : '').join('')} />)}
            </svg>
            <code className="select-all break-all text-xs">{invite.ticket.link}</code>
            <p>Expires {new Date(invite.ticket.expires * 1000).toLocaleTimeString()}</p>
          </>
        ) : <Button disabled={pending} onClick={issue}>Create private invitation</Button>}
      </DialogContent>
    </Dialog>
  )
}

export function MachinesPage() {
  const [open, setOpen] = useState(false)
  const status = useQuery({
    queryKey: ['machines'],
    queryFn: ({ signal }) => request<Status>('/machines', { signal }),
    refetchInterval: 5000,
  })
  return (
    <>
      <PageHeader title="Machines" actions={<Button onClick={() => setOpen(true)}>Add machine</Button>} />
      {open && <InviteDialog close={() => setOpen(false)} />}
      {status.isError && <p role="alert">Machine status unavailable. Retrying…</p>}
      {status.data && <>
        <p>Strategy {status.data.strategy} · Relay {status.data.relay}</p>
        <div className="overflow-auto">
          <table className="w-full text-left text-sm">
            <thead><tr>{['Machine', 'Status', 'Active / cap', 'Queued', 'Held accounts', 'Version', 'Age'].map((title) =>
              <th key={title} className="py-3">{title}</th>)}</tr></thead>
            <tbody>{status.data.machines.map((m) =>
              <tr key={m.name} className="border-t">
                <td className="py-3 font-medium">{m.name}</td><td>{m.status}{!m.enabled && ' · disabled'}</td>
                <td>{m.runs ?? '—'} / {m.cap ?? '—'}</td><td>{m.queued ?? '—'}</td>
                <td>{m.held_accounts ?? '—'}</td><td>{m.so_version}</td>
                <td>{m.status_age_s == null ? '—' : m.status_age_s + 's'}</td>
              </tr>)}</tbody>
          </table>
        </div>
        {status.data.machines.length === 0 && <p>No machines connected.</p>}
      </>}
    </>
  )
}
