const mount = document.documentElement.dataset.mount
const $ = selector => document.querySelector(selector)
const search = $('input[type=search]')
const finished = $('input[type=checkbox]')
const refreshMs = 2000
const staleMs = 2 * refreshMs
const text = value => String(value).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
const short = id => `<code title="${id}">${id.slice(0, 8)}</code>`
function time(stamp) {
  if (!stamp) return 'Pending'
  const date = new Date(stamp)
  return date.toDateString() === new Date().toDateString() ? date.toLocaleTimeString() : date.toLocaleString()
}
const active = run => ['RUNNING', 'PENDING'].includes(run.status)
const badge = (state, label = state[0] + state.slice(1).toLowerCase()) =>
  `<span class="badge" data-state="${state}">${label}</span>`

const mermaidUrl = document.currentScript.dataset.mermaid

function duration(run) {
  if (!run.startedAt) return '—'
  const ms = Math.max(0, Date.parse(run.finishedAt || run.capturedAt) - Date.parse(run.startedAt))
  return ms < 1000 ? `${ms} ms` : `${Math.floor(ms / 60000)}m ${Math.floor(ms / 1000) % 60}s`
}

function table(columns, rows, empty) {
  $('#table').innerHTML = rows.length ? `<table><thead><tr>${columns.map(c => `<th>${c}</th>`).join('')}</tr></thead>
    <tbody>${rows.map(row => `<tr>${row.map(cell => `<td>${cell}</td>`).join('')}</tr>`).join('')}</tbody></table>`
    : `<div class="empty">${search.value ? 'No matches for this filter.' : empty}</div>`
}

function list(runs, blueprints, detail) {
  const query = search.value.trim().toLowerCase()
  const matches = runs.filter(r => `${r.name} ${r.blueprint} ${blueprints ? '' : r.id}`.toLowerCase().includes(query))
  if (blueprints) {
    const groups = new Map()
    for (const run of matches) {
      if (!groups.has(run.blueprint)) groups.set(run.blueprint, { run, running: 0, finished: 0 })
      groups.get(run.blueprint)[run.isFinal ? 'finished' : 'running']++
    }
    table(['Blueprint', 'ID', 'Running', 'Finished'], Array.from(groups.values(), g =>
      [`<a href="${mount}/blueprints/${g.run.blueprint}">${text(g.run.name)}</a>`, short(g.run.blueprint), g.running, g.finished]), 'No running or retained executions yet.')
    return
  }
  const visible = matches.filter(r => detail || finished.checked || !r.isFinal)
  visible.sort((a, b) => Number(a.isFinal) - Number(b.isFinal) || Date.parse(b.startedAt) - Date.parse(a.startedAt))
  const columns = ['Execution', 'Status', 'Duration', 'Started']
  if (!detail) columns.push('Blueprint')
  table(columns, visible.map(r => [
    `<a href="${mount}/executions/${r.id}">${text(r.name)} ${short(r.id)}</a>`,
    badge(r.status) + (r.hasCleanupFailures ? ` ${badge('WAITING', 'Cleanup errors')}` : ''), duration(r), time(r.startedAt),
    ...detail ? [] : [`<a href="${mount}/blueprints/${r.blueprint}">View blueprint</a>`],
  ]), runs.length ? 'No active executions. Include finished to see recent runs.' : 'No executions in this registry yet.')
}

function stages(node) {
  return node.workers ? [node] : node.children.flatMap(stages)
}

function rate(value) {
  if (value == null) return '—'
  if (value > 0 && value < 0.1) return '<0.1'
  return value.toLocaleString('en-US', { maximumFractionDigits: 1 })
}

function throughput(run, previous, expired = false) {
  const recent = !run.isFinal && previous?.id === run.id
  const start = recent ? previous.capturedAt : run.root.startedAt
  const end = recent ? run.capturedAt : run.root.finishedAt || run.capturedAt
  const ms = Date.parse(end) - Date.parse(start)
  const stale = expired || (recent && ms > staleMs)
  const seconds = stale ? 0 : ms / 1000
  $('#interval').textContent = stale ? 'Live rates unavailable' : recent ? 'Latest interval · msg/s' : 'Run average · msg/s'
  // The blueprint fixes the order of both lists across snapshots.
  const before = recent ? [...stages(previous.root), ...previous.channels] : []
  return [...stages(run.root), ...run.channels].map((item, i) => {
    const perSecond = (count, prior = 0) => seconds > 0 ? (count - prior) / seconds : null
    const portRates = key => Object.fromEntries(Object.entries(item[key]).map(([path, count]) =>
      [path, perSecond(count, before[i]?.[key][path])]))
    const send = item.workers ? 'emitted' : 'sent'
    return { ...item, capturedAt: run.capturedAt, receiveRate: perSecond(item.received, before[i]?.received),
      sendRate: perSecond(item[send], before[i]?.[send]),
      ...item.workers ? { inputRates: portRates('receivedByChannel'), outputRates: portRates('emittedByChannel') } : {} }
  })
}

function animateEdge({ edge, dots, limit, duration, phase }, rate) {
  const requested = rate >= 1000 ? 4 : rate >= 100 ? 3 : rate >= 10 ? 2 : rate > 0 ? 1 : 0
  const count = Math.min(requested, limit)
  if (count === dots.length) return
  // Use the same clock across updates, with a stagger so arrows don't pulse in sync.
  const elapsed = (document.timeline.currentTime + phase) % duration
  while (dots.length > Math.min(1, count)) dots.pop().remove()
  while (dots.length < count) {
    const circle = document.createElementNS('http://www.w3.org/2000/svg', 'circle')
    circle.setAttribute('r', '4.5')
    circle.classList.add('activity')
    circle.style.offsetPath = `path('${edge.getAttribute('d')}')`
    circle.style.animationDuration = `${duration}ms`
    circle.style.animationDelay = `-${elapsed + duration * dots.length / count}ms`
    edge.parentNode.append(circle)
    dots.push(circle)
  }
}

function elapsed(nanos) {
  if (!nanos) return '0 ms'
  if (nanos < 1e6) return '<1 ms'
  return nanos < 1e9 ? `${Math.round(nanos / 1e6)} ms` : `${rate(nanos / 1e9)} s`
}

function breakdown(item, times = item.workers ? item.workerSnapshots.map(w => w.timing) : [item.bufferTiming]) {
  if (!times[0]) return []
  const categories = item.workers ? [
    ['Receiving', 'receivingNanos', 'RUNNING'], ['Sending', 'sendingNanos', 'WAITING'],
    ['Both', 'bothNanos', 'OPEN'], ['Processing', 'processingNanos', 'WORK'],
  ] : [['Empty', 'emptyNanos', 'RUNNING'], ['Partial', 'partialNanos', 'OPEN'], ['Full', 'fullNanos', 'WAITING']]
  const parts = categories.map(([label, key, state]) => ({ label, state, nanos: times.reduce((sum, t) => sum + t[key], 0) }))
  const total = parts.reduce((sum, part) => sum + part.nanos, 0)
  if (!total) return []
  return parts.map(part => ({ ...part, share: `${rate(100 * part.nanos / total)}%` }))
}

function progressLabel({current, total}) {
  if (total == null) return current.toLocaleString('en-US')
  return total ? `${(100 * current / total).toLocaleString('en-US', {maximumFractionDigits: 1})}%` : `${current} / 0`
}

function inspect(item, live, bottlenecks) {
  const rows = item.workers ? [['Workers', item.workers]] : [
    ['Capacity', item.capacity], ['Producers', item.producers.join(', ')], ['Consumers', item.consumers.join(', ')],
  ]
  if (item.progress) {
    const {current, total} = item.progress
    rows.push(['Progress', progressLabel(item.progress)])
    if (total != null) {
      rows.push(['Current', current.toLocaleString('en-US')], ['Total', total.toLocaleString('en-US')],
        ['Remaining', Math.max(0, total - current).toLocaleString('en-US')])
    }
  }
  if (bottlenecks) {
    for (const part of item.parts) rows.push([part.label, `${elapsed(part.nanos)} · ${part.share}`])
    if (!item.parts.length) rows.push(['Timing', item.capacity === 0 ? 'Rendezvous' : 'No samples'])
  } else if (live) {
    rows.push(['Status', item.status], ['Received', item.received], ['Receive rate (msg/s)', rate(item.receiveRate)],
      [item.workers ? 'Emit rate (msg/s)' : 'Send rate (msg/s)', rate(item.sendRate)])
    if (item.workers) {
      rows.push(['Active workers', item.activeWorkers], ['Emitted', item.emitted])
      if (item.lastProgressAt) rows.push(['Last transfer', time(item.lastProgressAt)])
      else if (item.finishedAt) rows.push(['Finished', time(item.finishedAt)])
      else rows.push(['Last transfer', 'No transfers'])
      for (const [label, counts, rates] of [['Input', item.receivedByChannel, item.inputRates], ['Output', item.emittedByChannel, item.outputRates]]) {
        for (const [path, count] of Object.entries(counts)) {
          rows.push([label, `${path} · ${count} · ${rates[path] == null ? '—' : rate(rates[path]) + '/s'}`])
        }
      }
    } else {
      rows.push(['Sent', item.sent], ['Estimated depth', depth(item)], ['Pending sends', item.pendingSends],
        ['Pending receives', item.pendingReceives], ['Pending cleanup', item.pendingCleanup])
    }
  }
  const workers = (item.workerSnapshots || []).map((worker, i) => {
    const timing = bottlenecks ? breakdown(item, [worker.timing]) : []
    let progress = ''
    if (worker.status === 'RUNNING') {
      const age = duration({startedAt: worker.lastProgressAt || worker.startedAt, capturedAt: item.capturedAt})
      progress = worker.lastProgressAt ? `<br>Last transfer ${age} ago` : `<br>Started ${age} ago · no transfers yet`
    }
    return `<p><b>Worker ${i + 1}</b> ${badge(worker.status)}
      <br>${worker.received} received · ${worker.emitted} emitted${progress}
      ${timing.filter(part => part.nanos).map(part => `<br>${part.label}: ${text(elapsed(part.nanos))} · ${text(part.share)}`).join('')}
      ${worker.pendingOperations.map(op => `<br>${op.operation} ${text(op.channelPath)} since ${time(op.since)}`).join('')}</p>`
  })
  $('#inspector').innerHTML = `<small>${item.workers ? 'Stage' : 'Channel'} · ${text(item.path)}</small>
    <h2>${text(item.path.split('/').at(-1))}</h2>
    ${bottlenecks ? `<small>${item.workers ? 'Combined worker time. Processing includes external I/O. Both means sending and receiving at once.' : 'Estimated buffer occupancy until drained or cancelled.'}</small>` : ''}
    <dl>${rows.map(([k,v]) => `<div><dt>${k}</dt><dd>${text(v)}</dd></div>`).join('')}</dl>${workers.join('')}`
}

// Match ChannelSnapshot.estimatedDepth, including rendezvous channels.
const depth = c => Math.min(c.capacity, Math.max(0, c.outstanding - c.pendingSends))

async function diagram(blueprint, live) {
  const { topology, mermaid: source } = blueprint
  $('pre').textContent = source
  const nodes = stages(topology.root)
  if (!nodes.length) {
    $('#graph').textContent = 'This blueprint has no stages.'
    return () => {}
  }
  const all = [...nodes, ...topology.channels]
  let elements
  try {
    await new Promise((resolve, reject) => {
      const script = document.createElement('script')
      script.src = mermaidUrl
      script.onload = resolve
      script.onerror = reject
      document.head.append(script)
    })
    mermaid.initialize({
      startOnLoad: false, securityLevel: 'strict', htmlLabels: false, theme: 'base', suppressErrorRendering: true,
      themeVariables: { fontFamily: 'system-ui', fontSize: '14px', clusterBkg: '#f1f6fa', clusterBorder: '#cbdce8', lineColor: '#8196a5' },
      flowchart: { rankSpacing: 28, nodeSpacing: 36, padding: 12, subGraphTitleMargin: { bottom: 12 } },
    })
    const { svg } = await mermaid.render(`diagram-${topology.id}`, source)
    $('#graph').innerHTML = svg
    // SVG labels can contain literal Mermaid entity codes. Decode into text, never markup.
    for (const part of document.querySelectorAll('#graph .text-inner-tspan')) {
      part.textContent = part.textContent.replace(/&#(\d+);/g, (_, code) => String.fromCharCode(code))
    }
    for (const group of document.querySelectorAll('#graph .cluster')) {
      const rect = group.querySelector('rect').getBBox()
      const label = group.querySelector('.cluster-label')
      label.setAttribute('transform', `translate(${rect.x + rect.width - label.getBBox().width - 10}, ${rect.y + 4})`)
    }
    elements = all.map((item, i) => {
      const id = item.workers ? `s${i}` : `c${i - nodes.length}`
      const el = $(`#graph .node[id*="flowchart-${id}-"]`)
      if (!el) throw new Error('Missing diagram node')
      return el
    })
  } catch (error) {
    // Large graphs can exceed Mermaid's rendering limits. Keep inspection available.
    $('#graph').innerHTML = '<p>Diagram unavailable. Select a stage or channel below.</p>'
    elements = all.map(item => {
      const button = document.createElement('button')
      button.textContent = `${item.workers ? 'Stage' : 'Channel'} · ${item.path}`
      $('#graph').append(button)
      return button
    })
  }
  $('#legend').innerHTML = live ? '<small id="interval"></small>' + badge('RUNNING') + badge('OPEN', 'Open') + badge('WAITING', 'Sender waiting') + badge('COMPLETED', 'Done')
    : badge('STAGE') + badge('CHANNEL')
  const arrows = []
  topology.channels.forEach((channel, i) => {
    function connect(direction, sending) {
      const paths = channel[direction]
      for (const path of paths) {
        const stage = nodes.findIndex(node => node.path === path)
        const route = sending ? `s${stage}_c${i}` : `c${i}_s${stage}`
        const edge = $(`#graph .edgePaths path[data-id="L_${route}_0"]`)
        if (!edge) continue
        // Leave 6px at each end for the node borders (see the transfer keyframes).
        const length = edge.getTotalLength() - 12
        if (length <= 0) continue
        arrows.push({
          edge, channel: nodes.length + i, stage, shared: paths.length > 1, sending, dots: [],
          limit: Math.max(1, Math.floor(length / 24)),
          duration: Math.max(800, length * edge.getScreenCTM().a / 30 * 1000),
          phase: arrows.length * 137,
        })
      }
    }
    connect('producers', true)
    connect('consumers', false)
  })
  let selected, items, previous
  let view = 'Status'
  const buttons = document.querySelectorAll('#views button')
  for (const button of buttons) button.onclick = () => {
    view = button.textContent
    for (const other of buttons) other.setAttribute('aria-pressed', other === button)
    paint()
  }
  elements.forEach((el, i) => {
    const item = all[i]
    el.setAttribute('role', 'button')
    el.setAttribute('tabindex', '0')
    el.setAttribute('aria-label', `${item.workers ? 'Stage' : 'Channel'} ${item.path}`)
    el.onclick = () => {
      selected = i
      paint()
      if (matchMedia('(max-width: 740px)').matches) $('#inspector').scrollIntoView({ block: 'nearest' })
    }
    el.onkeydown = event => {
      if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); el.onclick() }
    }
  })
  function paint() {
    const bottlenecks = view === 'Bottlenecks'
    if (!$('#views').hidden) {
      $('#legend').innerHTML = bottlenecks
        ? badge('RUNNING', 'Receiving / empty') + badge('WAITING', 'Sending / full') + badge('WORK', 'Processing') + '<small>Largest share of time</small>'
        : view === 'Throughput' ? '<small>Run average · msg/s</small>'
          : badge('COMPLETED', 'Done') + badge('FAILED', 'Failed') + badge('CANCELLED', 'Cancelled')
    }
    elements.forEach((el, i) => {
      const item = items[i]
      el.setAttribute('aria-pressed', selected === i)
      el.dataset.state = item.pendingSends ? 'WAITING' : item.status || (item.workers ? 'STAGE' : 'CHANNEL')
      if (!live) return
      const parts = el.querySelectorAll('.text-inner-tspan')
      if (parts.length >= 2) {
        const last = parts[parts.length - 1]
        const metrics = []
        el.querySelector('.progress-track')?.remove()
        if (item.progress && view === 'Status') {
          metrics.push(progressLabel(item.progress))
          const {current, total} = item.progress
          if (total > 0) {
            const box = el.querySelector('.label-container').getBBox()
            const track = document.createElementNS(el.namespaceURI, 'g')
            track.classList.add('progress-track')
            for (const fraction of [1, Math.min(1, current / total)]) {
              const line = document.createElementNS(el.namespaceURI, 'line')
              line.setAttribute('x1', box.x + 10)
              line.setAttribute('x2', box.x + 10 + (box.width - 20) * fraction)
              line.setAttribute('y1', box.y + box.height - 7)
              line.setAttribute('y2', box.y + box.height - 7)
              track.append(line)
            }
            el.append(track)
          }
        }
        if (bottlenecks) {
          const [main] = [...item.parts].sort((a, b) => b.nanos - a.nanos)
          el.dataset.state = main?.state || 'OPEN'
          if (main) metrics.push(`${main.share} ${main.label.toLowerCase()}`)
          else if (item.capacity === 0) metrics.push('rendezvous')
        } else if (item.workers) {
          if (item.receiveRate != null && (active(item) || view === 'Throughput')) {
            if (Object.keys(item.inputRates).length) metrics.push(`${rate(item.receiveRate)} in`)
            if (Object.keys(item.outputRates).length) metrics.push(`${rate(item.sendRate)} out`)
          }
        } else if (item.receiveRate != null && (view === 'Throughput' || item.status === 'OPEN' || item.status === 'DRAINING')) {
          metrics.push(`${rate(item.receiveRate)}/s`)
        }
        parts[parts.length - 2].textContent = metrics.length ? ' ·' : ''
        last.textContent = metrics.length ? ` ${metrics.join(' · ')}` : ''
        const line = last.parentNode
        line.removeAttribute('textLength')
        const available = el.querySelector('.label-container').getBBox().width - (item.workers ? 20 : 32)
        if (line.getComputedTextLength() > available) {
          line.setAttribute('lengthAdjust', 'spacingAndGlyphs')
          line.setAttribute('textLength', available)
        }
      }
    })
    inspect(items[selected], live, bottlenecks)
  }
  let staleTimer
  function stopActivity() {
    for (const arrow of arrows) animateEdge(arrow, 0)
  }
  return snapshot => {
    items = snapshot ? throughput(snapshot, previous) : all
    if (snapshot?.isFinal) {
      $('#views').hidden = false
      for (const item of items) item.parts = breakdown(item)
    }
    if (selected === undefined) selected = Math.max(0, items.findIndex(item => item.pendingSends || item.status === 'FAILED'))
    paint()
    clearTimeout(staleTimer)
    if (snapshot && !snapshot.isFinal && !matchMedia('(prefers-reduced-motion: reduce)').matches) {
      const since = Date.parse(snapshot.capturedAt) - refreshMs
      for (const arrow of arrows) {
        const { channel, stage, shared, sending } = arrow
        const queue = items[channel]
        if (!previous) {
          // Only a unique endpoint can use the channel timestamp before the first delta.
          const last = sending ? queue.lastSentAt : queue.lastReceivedAt
          if (shared || !(Date.parse(last) >= since)) continue
        }
        const rates = sending ? items[stage].outputRates : items[stage].inputRates
        animateEdge(arrow, rates[queue.path])
      }
    } else {
      stopActivity()
    }
    if (snapshot && !snapshot.isFinal) {
      staleTimer = setTimeout(() => {
        stopActivity()
        items = throughput(snapshot, null, true)
        paint()
      }, staleMs)
    }
    previous = snapshot
  }
}

function failures(run) {
  const cleanup = run.cleanupFailures
  if (run.isFinal && run.cleanup) {
    const stats = run.cleanup
    $('#cleanup').hidden = false
    $('#cleanup').textContent = `Cleanup · onCleanup: ${stats.callbacks} · onUndelivered: ${stats.undelivered} · ${elapsed(stats.totalNanos)} combined · Exceptions: ${cleanup.count}${cleanup.fatal ? ' · fatal error' : ''}`
  }
  const messages = [run.firstFailure, ...cleanup.entries, cleanup.fatal].filter(Boolean).map(f => {
    const path = f.path || f.stagePath + (f.worker == null ? '' : `/worker-${f.worker}`)
    const kind = f === run.firstFailure ? 'Execution' : f === cleanup.fatal ? 'Fatal cleanup' : 'Cleanup'
    return `${kind} · ${time(f.occurredAt)} · ${path}: ${f.exceptionType}: ${f.message || ''}`
  })
  if (cleanup.count > cleanup.entries.length) messages.push(`${cleanup.count - cleanup.entries.length} more cleanup failures`)
  $('#errors').innerHTML = messages.map(m => `<div class="error">${text(m)}</div>`).join('')
}

function navigate() {
  const [page, id] = location.pathname.slice(mount.length + 1).split('/')
  const blueprints = page === 'blueprints'
  const live = id && !blueprints
  const title = blueprints ? 'Blueprints' : 'Executions'
  document.querySelectorAll('nav a').forEach(a => a.toggleAttribute('aria-current', a.textContent === title))
  $('#heading').innerHTML = `<h1>${title}</h1>`
  $('#diagram').hidden = !id
  $('#listing').hidden = !!live
  $('.tools').hidden = !!id
  $('label').hidden = blueprints
  let draw, runs = []
  const refresh = () => list(runs, blueprints && !id, !!id)
  search.oninput = finished.onchange = refresh

  async function read(path) {
    const response = await fetch(`${mount}/api/${path}`, {signal: AbortSignal.timeout(10000)})
    if (response.status === 404) throw new Error('No longer in the registry')
    if (!response.ok) throw new Error('Monitor unavailable')
    return response.json()
  }
  async function poll() {
    try {
      const run = live ? await read(`executions/${encodeURIComponent(id)}`) : null
      if (!live) {
        runs = await read('executions')
        if (id) runs = runs.filter(r => r.blueprint === id)
        if (id && !runs.length) throw new Error('No longer in the registry')
        refresh()
      }
      if (id && !draw) {
        const blueprint = await read(`blueprints/${encodeURIComponent(run?.topology.id || id)}`)
        draw = await diagram(blueprint, !!live)
        if (!live) $('#heading').innerHTML = `<small>Blueprint · ${short(blueprint.topology.id)}</small><h1>${text(blueprint.topology.name)}</h1>`
      }
      $('#notice').textContent = ''
      if (live) {
        $('#heading').innerHTML = `<small>Execution · ${short(run.id)} · ${duration({...run.root, capturedAt:run.capturedAt})} · <a href="${mount}/blueprints/${run.topology.id}">View blueprint</a></small>
          <h1>${text(run.topology.name)} ${badge(run.root.status)}</h1>`
        failures(run)
      }
      draw?.(run)
      $('#connection').textContent = `Updated ${new Date().toLocaleTimeString()}`
      if (run?.isFinal) return
    } catch (error) {
      $('#connection').textContent = 'Updates paused'
      $('#notice').textContent = error.name === 'TimeoutError' ? 'Monitor request timed out. Retrying…' : error.message
      if (error.message === 'No longer in the registry') return
    }
    setTimeout(poll, refreshMs)
  }
  poll()
}
navigate()
