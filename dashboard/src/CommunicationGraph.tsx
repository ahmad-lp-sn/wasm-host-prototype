import { useCallback, useEffect, useMemo, useReducer, useRef, useState } from 'react';
import { ReactFlow, Background, Controls, Handle, Position, MarkerType, useNodesState, type Node, type NodeProps, type Edge, type ReactFlowInstance } from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { ANIMATION_LIMIT, demoReducer, demoSteps } from './store';
import type { ModuleMetric, RoutingObservation } from './types';

function GuestNode({ data, selected }: NodeProps) {
  return <div className={`graph-node ${data.host ? 'host-node' : ''} ${selected ? 'selected' : ''}`}>
    <Handle type="target" position={Position.Top} /><Handle type="source" position={Position.Bottom} />
    <span className="node-icon">{data.host ? '▦' : '⬡'}</span>
    <strong>{String(data.label)}</strong><small>{String(data.detail || '')}</small>
  </div>;
}
const nodeTypes = { guest: GuestNode };
const palette = ['#9eacff', '#5de4be', '#efc880', '#f3a1d7', '#8dd5ff'];
export function kindColor(kind: string) {
  return palette[[...kind].reduce((n, c) => n + c.charCodeAt(0), 0) % palette.length];
}
export function CommunicationGraph({ modules, count, events, animationEvents, reduced, live }: {
  modules: ModuleMetric[]; count: number; events: RoutingObservation[]; animationEvents: RoutingObservation[]; reduced: boolean; live: boolean;
}) {
  const [mode, setMode] = useState<'live' | 'demo'>('live');
  const [demo, demoDispatch] = useReducer(demoReducer, { step: 0, playing: false });
  const [speed, setSpeed] = useState(1);
  const [inspection, setInspection] = useState('');
  const [now, setNow] = useState(Date.now());
  const flow = useRef<ReactFlowInstance | null>(null);
  const ids = useMemo(() => modules.length ? modules.map(m => m.id).sort() : Array.from({ length: count }, (_, i) => `signal-${i + 1}`), [modules, count]);
  const identity = ids.join('|');
  const makeNodes = useCallback((): Node[] => [
    { id: '__host', type: 'guest', position: { x: 380, y: 300 }, data: { label: 'Host bus', host: true, detail: 'Accept → route → enqueue' } },
    ...ids.map((id, i) => {
      const angle = (i / ids.length) * Math.PI * 2 - Math.PI / 2;
      return { id, type: 'guest', position: { x: 380 + Math.cos(angle) * Math.max(340, ids.length * 32), y: 300 + Math.sin(angle) * Math.max(260, ids.length * 26) }, data: { label: id, detail: 'Isolated Wasm store' } };
    }),
  ], [identity]); // Layout changes only when guest identity changes.
  const [nodes, setNodes, onNodesChange] = useNodesState(makeNodes());
  useEffect(() => {
    setNodes(makeNodes());
    const timer = setTimeout(() => { void flow.current?.fitView({ padding: .15 }); }, 100);
    return () => clearTimeout(timer);
  }, [makeNodes, setNodes]);
  useEffect(() => {
    setNodes(current => current.map(node => {
      const module = modules.find(m => m.id === node.id);
      return module ? { ...node, data: { ...node.data, detail: `${module.state} · ${module.health || 'unknown'} · ↻${module.restart_count ?? 0}` } } : node;
    }));
  }, [modules, setNodes]);
  useEffect(() => {
    if (mode !== 'demo' || !demo.playing) return;
    const timer = setInterval(() => demoDispatch('step'), 1600 / speed);
    return () => clearInterval(timer);
  }, [mode, demo.playing, speed]);
  useEffect(() => {
    if (!live || mode !== 'live') return;
    const timer = setInterval(() => setNow(Date.now()), 250);
    return () => clearInterval(timer);
  }, [live, mode]);
  const animatedEvents = live ? animationEvents.filter(e => now - e.timestamp_ms < 1500 && e.timestamp_ms - now < 5000) : [];
  const edges = useMemo((): Edge[] => {
    const physical: Edge[] = ids.flatMap(id => {
      const sourceEvents = events.filter(e => e.from === id && e.stage === 'accepted');
      const targetEvents = events.filter(e => e.to === id && e.stage === 'delivered');
      return [
        { id: `in:${id}`, source: id, target: '__host', data: { detail: `${sourceEvents.length} retained bus acceptances from ${id}` }, style: { stroke: '#455872', strokeWidth: 1.5 }, markerEnd: { type: MarkerType.ArrowClosed, color: '#455872' } },
        { id: `out:${id}`, source: '__host', target: id, data: { detail: `${targetEvents.length} retained destination enqueues to ${id}` }, style: { stroke: '#455872', strokeWidth: 1.5 }, markerEnd: { type: MarkerType.ArrowClosed, color: '#455872' } },
        { id: `topology:${id}`, source: id, target: ids[(ids.indexOf(id) + 1) % ids.length], style: { stroke: '#728095', strokeDasharray: '4 7', opacity: .3 }, data: { detail: 'Logical ring only. Guest traffic travels through the host, never directly on this edge.' } },
      ];
    });
    const highlights: Edge[] = mode === 'live' ? animatedEvents.flatMap((event, i) => {
      const guest = event.stage === 'accepted' ? event.from : event.to;
      if (!ids.includes(guest)) return [];
      const failed = event.stage === 'failed';
      return [{
        id: `observation:${i}:${event.message_id}:${event.stage}`,
        source: event.stage === 'accepted' ? guest : '__host',
        target: event.stage === 'accepted' ? '__host' : guest,
        animated: !reduced && !failed,
        label: failed ? '× failure' : event.kind,
        style: { stroke: failed ? '#ff8989' : kindColor(event.kind), strokeWidth: 3, strokeDasharray: failed ? '5 5' : undefined },
        labelStyle: { fill: '#e6edf7', fontSize: 10 }, labelBgStyle: { fill: '#182131' },
        markerEnd: failed ? undefined : { type: MarkerType.ArrowClosed, color: kindColor(event.kind) },
        data: { detail: `${event.message_id} · ${event.stage} · ${event.from} → host → ${event.to} · ${event.error || 'Enqueue is not proof of guest processing.'}` },
      }];
    }) : demo.step < 2 ? [] : [
      { id: 'demo-in', source: ids[demo.step % ids.length], target: '__host', animated: !reduced && demo.playing, style: { stroke: '#efc880', strokeWidth: 3 }, label: 'illustrative' },
      { id: 'demo-out', source: '__host', target: ids[(demo.step + 1) % ids.length], animated: !reduced && demo.playing && demo.step !== 5, style: { stroke: demo.step === 5 ? '#ff8989' : '#efc880', strokeWidth: 3 }, label: demo.step === 5 ? 'recovery' : 'illustrative' },
    ];
    return [...physical, ...highlights];
  }, [identity, events, animationEvents, mode, demo.step, demo.playing, reduced, live, now]);
  return <section className="panel graph-panel">
    <div className="section-head"><div><span className="eyebrow">Communication explorer</span><h2>Every path goes through the host</h2></div>
      <div className="segmented" aria-label="Graph mode">
        <button aria-pressed={mode === 'live'} onClick={() => setMode('live')}>Observed live</button>
        <button aria-pressed={mode === 'demo'} onClick={() => setMode('demo')}>Illustrative demo</button>
      </div>
    </div>
    {mode === 'demo' ? <div className="demo-bar"><strong>DEMO · {demoSteps[demo.step]}</strong>
      <button onClick={() => demoDispatch('toggle')}>{demo.playing ? 'Pause demo' : 'Play demo'}</button>
      <button onClick={() => demoDispatch('step')}>Step</button><button onClick={() => demoDispatch('reset')}>Reset</button>
      <label>Speed<select value={speed} onChange={e => setSpeed(Number(e.target.value))}><option value={.5}>0.5×</option><option value={1}>1×</option><option value={2}>2×</option></select></label>
      <span>No workload commands or telemetry are generated.</span>
    </div> : <p className="hint">Solid paths: actual host-mediated routing. Dashed ring: logical topology only. Animation is a slowed representation, capped at {ANIMATION_LIMIT} observations/frame. Failed routing never implies delivery.</p>}
    <div className="graph-canvas">
      <ReactFlow nodes={nodes} edges={edges} nodeTypes={nodeTypes} onNodesChange={onNodesChange}
        onInit={instance => { flow.current = instance; }}
        onNodeClick={(_, node) => {
          const module = modules.find(m => m.id === node.id);
          setInspection(module ? `${module.id} · sent ${module.messages_sent} · received ${module.messages_received} · busy ${(module.busy_micros / 1000).toFixed(1)} ms wall time` : 'Host bus: acceptance precedes destination enqueue. No direct guest-to-guest path.');
        }}
        onEdgeClick={(_, edge) => setInspection(String(edge.data?.detail || 'Illustrative demo path, not observed traffic.'))}
        fitView minZoom={.2} maxZoom={2} colorMode="dark" proOptions={{ hideAttribution: false }}>
        <Background color="#334057" gap={24} /><Controls showInteractive={false} />
      </ReactFlow>
    </div>
    <div className="graph-legend"><span>● Accepted: guest → bus</span><span>● Delivered: bus → destination enqueue</span><span className="danger-text">× Failed routing</span><span>┄ Logical ring</span>{[...new Set(events.map(e => e.kind))].slice(0, 8).map(kind => <span style={{ color: kindColor(kind) }} key={kind}>● {kind}</span>)}</div>
    <p className="inspection" role="status">{inspection || 'Select a node or edge to inspect. Drag nodes to arrange; pan, zoom, or fit with graph controls.'}</p>
  </section>;
}
