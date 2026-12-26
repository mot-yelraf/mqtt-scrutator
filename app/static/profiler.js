/* Periodically render bounded broker snapshots without streaming individual messages. */
(() => {
  const byId = (id) => document.getElementById(id);
  const {api, tr, formatNumber, formatDate, speech} = PWAF;
  const text = (id, value) => { byId(id).textContent = value; };
  const show = (id, visible) => { byId(id).hidden = !visible; };
  const number = (value, digits = 0) => value == null ? '—' :
    formatNumber(value, {maximumFractionDigits: digits});
  const clock = (seconds) => formatDate(new Date(seconds * 1000), {timeStyle: 'medium'});
  const dialog = byId('broker-dialog');
  const form = byId('broker-form');
  const submit = form.querySelector('[type=submit]');
  const cancel = byId('cancel-broker');
  const connectionFields = byId('broker-connection');
  const filterFields = byId('broker-filters');
  const toggleMonitor = byId('toggle-monitor');
  const restartMonitor = byId('restart-monitor');
  const filter = byId('topic-search');
  const topicRows = byId('topic-rows');
  const topicEntries = new Map();
  const buttons = new Map();
  const lastEvent = new Map();
  let monitors = [];
  let selected;
  let selectedTopic;
  let renderedPayload;
  let editing;
  let dialogMode;
  let pickerVersion = 0;
  let hiddenTopics;
  let hiddenBranches;
  let savedExclusions;
  let {voiceAction, voiceCondition} = document.querySelector('.profiler').dataset;
  let changingMonitor = false;
  let removingBroker = false;
  let detailVersion = 0;
  let refreshVersion = 0;
  let searchTimer;
  let pollTimer;

  function report(id, message = '', error = false) {
    PWAF.status(byId(id), message, error);
    show(id, Boolean(message));
  }

  function node(tag, content, className = '') {
    const element = document.createElement(tag);
    element.textContent = content;
    element.className = className;
    return element;
  }

  function renderBrokers() {
    const ids = new Set(monitors.map((broker) => broker.id));
    for (const [id, entry] of buttons) {
      if (ids.has(id)) continue;
      entry.button.remove();
      buttons.delete(id);
      lastEvent.delete(id);
    }
    for (const broker of monitors) {
      let entry = buttons.get(broker.id);
      if (!entry) {
        const button = node('button', '');
        button.type = 'button';
        const name = node('span', broker.name);
        const state = node('small', '');
        button.append(name, state);
        button.addEventListener('click', () => {
          if (broker.id === selected) {
            const current = monitors.find((monitor) => monitor.id === selected);
            if (Array.isArray(current?.excluded_topics)) openDialog(current);
          } else {
            selectBroker(broker.id);
          }
        });
        byId('broker-list').append(button);
        entry = {button, state};
        buttons.set(broker.id, entry);
      }
      const active = broker.id === selected;
      entry.button.setAttribute('aria-pressed', String(active));
      if (active && Array.isArray(broker.excluded_topics)) {
        entry.button.setAttribute('aria-haspopup', 'dialog');
        entry.button.setAttribute('aria-controls', 'broker-dialog');
        entry.button.title = tr('Edit filters');
      } else {
        entry.button.removeAttribute('aria-haspopup');
        entry.button.removeAttribute('aria-controls');
        entry.button.removeAttribute('title');
      }
      entry.state.textContent = tr(broker.paused ? 'Paused' : broker.state);
    }
    text('broker-count', number(monitors.length));
    show('no-brokers', monitors.length === 0);
  }

  function renderTrend(trend, bucketSeconds, paused) {
    const peak = Math.max(0, ...trend);
    const duration = trend.length * bucketSeconds;
    const seconds = number(bucketSeconds);
    text('trend-description', tr('Live deliveries per {seconds} seconds', {seconds}));
    text('trend-start', '−' + number(duration) + ' s');
    text('trend-middle', '−' + number(duration / 2) + ' s');
    text('trend-end', tr(paused ? 'Paused' : 'Now'));
    byId('trend').setAttribute('aria-label', trend.some((value) => value !== null)
      ? tr('Live deliveries per {seconds} seconds. Peak {value}.', {seconds, value: number(peak)})
      : tr('Waiting for traffic data'));
    text('trend-peak', trend.some((value) => value !== null)
      ? tr('Peak {value}', {value: number(peak)}) : '—');
    byId('trend').replaceChildren(...trend.map((value, index) => {
      const bar = node('span', '', value === null ? 'bar missing' : 'bar');
      bar.style.height = peak ? ((value || 0) / peak) * 100 + '%' : '0';
      if (value !== null) bar.title = tr('{value} deliveries · {seconds}s ago', {
        value: number(value), seconds: number((trend.length - index) * bucketSeconds),
      });
      return bar;
    }));
  }

  function renderSummary(broker) {
    if (!broker) return;
    byId('edit-broker').disabled = !Array.isArray(broker.excluded_topics);
    toggleMonitor.dataset.paused = String(Boolean(broker.paused));
    const monitorLabel = tr(broker.paused ? 'Start monitoring' : 'Pause monitoring');
    toggleMonitor.setAttribute('aria-label', monitorLabel);
    toggleMonitor.title = monitorLabel;
    show('monitor-actions', typeof broker.paused === 'boolean' && !broker.needs_credentials);
    show('connect-broker', Boolean(broker.needs_credentials));
    show('credential-storage', broker.credentials_saved === false && !broker.needs_credentials);
    text('broker-name', broker.name);
    const host = broker.host.includes(':') ? '[' + broker.host + ']' : broker.host;
    text('broker-endpoint', host + ':' + broker.port + (broker.tls ? ' · TLS' : ' · TCP'));
    text('broker-status', tr(broker.status_message));
    show('broker-status', Boolean(broker.status_message));
    text('traffic-filter', broker.topic_filter);
    text('traffic-status', tr(broker.traffic));
    text('system-status', tr(broker.system));
    text('message-rate', number(broker.rate, 1));
    text('message-total', number(broker.messages));
    text('topic-count', number(broker.topic_count));
    text('byte-total', tr('{value} payload bytes', {value: number(broker.payload_bytes)}));
    text('retained-total', tr('{value} retained deliveries', {value: number(broker.retained)}));
    for (const key of ['connected_clients', 'subscriptions', 'retained_messages']) {
      text(key.replaceAll('_', '-'), number(broker.metrics[key]?.value));
    }
    const seen = Math.max(0, ...Object.values(broker.metrics).map((metric) => metric.seen));
    text('metric-age', seen
      ? tr('Last telemetry {time}', {time: clock(seen)})
      : tr('No broker counts received.'));
    renderTrend(broker.trend, broker.bucket_seconds ?? 2, broker.paused);
  }

  function makeTopicRow(topic) {
    const row = node('tr', '');
    const button = node('button', topic.name, 'topic-button topic-value');
    button.type = 'button';
    button.title = topic.name;
    button.setAttribute('aria-controls', 'topic-payload');
    const name = node('td', '');
    name.append(button);
    const counts = node('td', '');
    const gap = node('td', '');
    const seen = node('td', '');
    row.append(name, counts, gap, seen);
    row.addEventListener('click', () => {
      button.focus({preventScroll: true});
      if (selectedTopic === topic.key) return;
      selectedTopic = topic.key;
      for (const [key, entry] of topicEntries) markTopic(entry, key === selectedTopic);
      renderPayload(null);
      void refreshDetail();
    });
    return {row, button, counts, gap, seen};
  }

  function markTopic(entry, active) {
    entry.row.classList.toggle('is-selected', active);
    entry.button.setAttribute('aria-pressed', String(active));
  }

  function renderTopics(topics) {
    const focused = document.activeElement;
    const keys = new Set(topics.map((topic) => topic.key));
    for (const [key, entry] of topicEntries) {
      if (keys.has(key)) continue;
      entry.row.remove();
      topicEntries.delete(key);
    }
    let next = topicRows.firstElementChild;
    for (const topic of topics) {
      let entry = topicEntries.get(topic.key);
      if (!entry) {
        entry = makeTopicRow(topic);
        topicEntries.set(topic.key, entry);
      }
      markTopic(entry, topic.key === selectedTopic);
      entry.counts.textContent = number(topic.messages) + ' / ' + number(topic.retained);
      entry.gap.textContent = topic.interval == null ? '—' : number(topic.interval, 2) + ' s';
      entry.seen.textContent = clock(topic.last_seen);
      if (entry.row !== next) topicRows.insertBefore(entry.row, next);
      next = entry.row.nextElementSibling;
    }
    if (focused?.matches('.topic-button') && focused !== document.activeElement) {
      (focused.isConnected ? focused : filter).focus({preventScroll: true});
    }
  }

  function formatJson(value) {
    try {
      JSON.parse(value);
    } catch {
      return value;
    }
    // Format the original tokens to preserve large numbers and repeated keys.
    const tokens = value.match(/"(?:\\.|[^"\\])*"|[{}\[\],:]|[^{}\[\],:\s"]+/g);
    const result = document.createDocumentFragment();
    let depth = 0;
    const newline = () => '\n' + '\t'.repeat(Math.min(depth, 24));
    tokens.forEach((token, index) => {
      const previous = tokens[index - 1];
      const next = tokens[index + 1];
      if (token === '}' || token === ']') {
        depth--;
        if (previous !== '{' && previous !== '[') result.append(newline());
      }
      if (token.startsWith('"')) {
        result.append(node('span', token, next === ':' ? 'json-key' : 'json-string'));
      } else if (/^[-\da-z]/.test(token)) {
        result.append(node('span', token, 'json-literal'));
      } else {
        result.append(token);
      }
      if (token === '{' || token === '[') {
        depth++;
        if (next !== '}' && next !== ']') result.append(newline());
      }
      if (token === ',') result.append(newline());
      if (token === ':') result.append(' ');
    });
    return result;
  }

  function renderPayload(payload) {
    show('payload-status', !payload);
    show('payload-detail', Boolean(payload));
    if (!payload) {
      renderedPayload = null;
      text('payload-status', tr(selectedTopic ? 'Loading payload…' : 'Select a topic to view its last payload.'));
      return;
    }
    text('payload-topic', payload.name);
    text('payload-meta', tr('{bytes} B · QoS {qos}', {
      bytes: number(payload.last_bytes), qos: number(payload.qos),
    }));
    show('payload-truncated', payload.truncated);
    if (renderedPayload?.key !== payload.key || renderedPayload.value !== payload.value ||
        renderedPayload.kind !== payload.kind || renderedPayload.truncated !== payload.truncated) {
      const content = payload.kind === 'binary' ? tr('Binary · {hex}', {hex: payload.value})
        : payload.kind === 'empty' ? tr('Empty')
        : payload.truncated ? payload.value : formatJson(payload.value);
      const code = byId('payload-value');
      code.replaceChildren(content);
      if (renderedPayload?.key !== payload.key) code.parentElement.scrollTo(0, 0);
    }
    renderedPayload = payload;
  }

  function renderDetails(broker) {
    if (!broker.selected_payload) selectedTopic = undefined;
    renderTopics(broker.topics);
    renderPayload(broker.selected_payload);
    const prefixes = (broker.topic_prefixes ?? []).map((prefix) =>
      node('li', prefix || tr('(empty first level)')));
    byId('observed-topic-prefixes').replaceChildren(...(prefixes.length ? prefixes : [node('li', '—')]));
    const waiting = filter.value ? 'No matching topics.' : 'Waiting for messages on this filter.';
    text('no-topics', tr(waiting));
    show('no-topics', broker.topics.length === 0);
    const matched = tr('Showing {shown} of {matches}', {
      shown: number(broker.topics.length), matches: number(broker.matches),
    });
    const evictions = broker.evictions ? ' · ' + tr('{value} cache evictions', {
      value: number(broker.evictions),
    }) : '';
    text('topic-help', matched + evictions);
    byId('client-rows').replaceChildren(...broker.clients.map((event) => observation(event,
      event.address || '')));
    byId('subscription-rows').replaceChildren(...broker.subscription_events.map((event) =>
      observation(event, event.filter)));
    show('client-activity', broker.clients.length > 0);
    show('subscription-activity', broker.subscription_events.length > 0);
  }

  function observation(event, value) {
    const item = node('li', event.client, 'topic-value');
    const parts = [tr(event.event), value, clock(event.seen)].filter(Boolean);
    item.append(node('small', parts.join(' · ')));
    return item;
  }

  async function refreshDetail() {
    if (!selected) return;
    const version = ++detailVersion;
    const key = selected;
    try {
      const query = new URLSearchParams({q: filter.value});
      if (selectedTopic) query.set('topic', selectedTopic);
      const broker = await api('/api/brokers/' + key + '?' + query);
      if (version === detailVersion && key === selected) {
        renderSummary(broker);
        renderDetails(broker);
      }
    } catch (error) {
      if (version === detailVersion && error.status !== 404) report('page-status', error.message, true);
    }
  }

  function selectBroker(key) {
    if (key !== selected) {
      filter.value = '';
      selectedTopic = undefined;
    }
    selected = key;
    renderBrokers();
    byId('edit-broker').disabled = !selected;
    byId('remove-broker').disabled = !selected || removingBroker;
    if (!selected) show('monitor-actions', false);
    show('broker-detail', Boolean(selected));
    show('dashboard-empty', !selected);
    if (selected) {
      const broker = monitors.find((entry) => entry.id === selected);
      renderSummary(broker);
      renderDetails({topics: [], matches: 0, clients: [], subscription_events: []});
      void refreshDetail();
    }
  }

  function announceChanges() {
    const announcements = [];
    for (const monitor of monitors) {
      const previous = lastEvent.get(monitor.id);
      lastEvent.set(monitor.id, monitor.event_number);
      if (!speech.available || voiceAction !== 'speak' || previous === undefined) continue;
      const transitions = monitor.connection_events ?? (
        monitor.event ? [{event: monitor.event, number: monitor.event_number}] : []
      );
      for (const transition of transitions) {
        const condition = transition.event === 'Broker disconnected' ? 'disconnect' : 'reconnect';
        if (transition.number > previous &&
            (voiceCondition === condition || voiceCondition === 'disconnect and reconnect')) {
          announcements.push(tr(transition.event + ': {name}', {name: monitor.name}));
        }
      }
    }
    if (announcements.length) speak(announcements.join('. '));
  }

  function speak(message) {
    text('voice-status', message);
    speech.speak(message).catch((error) => text('voice-status', error.message));
  }

  async function refresh(preferred) {
    clearTimeout(pollTimer);
    const version = ++refreshVersion;
    try {
      const data = await api('/api/brokers');
      if (version !== refreshVersion) return;
      monitors = data;
      report('page-status');
      announceChanges();
      const key = [preferred, selected].find((id) => data.some((item) => item.id === id))
        ?? data[0]?.id;
      if (key !== selected) {
        selectBroker(key);
      } else {
        renderBrokers();
        await refreshDetail();
      }
    } catch {
      if (version === refreshVersion) report('page-status', tr('Dashboard connection lost. Retrying.'), true);
    } finally {
      if (version === refreshVersion) pollTimer = setTimeout(refresh, 1800);
    }
  }

  function topicCheckbox(label, change) {
    const row = node('label', '', 'checkbox-label topic-value');
    const input = document.createElement('input');
    input.type = 'checkbox';
    input.addEventListener('change', () => change(input.checked));
    row.append(input, node('span', label));
    return {row, input};
  }

  function renderTopicChoices(choices) {
    hiddenTopics = new Map(Object.entries(choices.hidden_topics));
    hiddenBranches = new Map(Object.entries(choices.hidden_branches));
    savedExclusions = new Set(choices.excluded_topics);
    const branches = Object.entries(choices.branches).sort((a, b) => a[1].localeCompare(b[1]));
    const groups = new Map(branches.map(([key, name]) => [key, makeTopicGroup(key, name)]));
    const rules = node('fieldset', '');
    const ruleRows = node('div', '', 'topic-choice-grid');
    rules.append(node('legend', tr('Saved topic filters')), ruleRows);
    for (const rule of savedExclusions) {
      const {row, input} = topicCheckbox(rule, (checked) => {
        if (checked) savedExclusions.add(rule);
        else savedExclusions.delete(rule);
        for (const group of groups.values()) group.update();
      });
      input.checked = true;
      ruleRows.append(row);
    }
    const topics = choices.topics.sort((a, b) => a.name.localeCompare(b.name));
    for (const topic of topics) {
      if (!groups.has(topic.branch_key)) groups.set(topic.branch_key, makeTopicGroup(null, ''));
      const group = groups.get(topic.branch_key);
      const checkbox = topicCheckbox(topic.name, (checked) => {
        if (checked) hiddenTopics.set(topic.key, topic.name);
        else hiddenTopics.delete(topic.key);
        group.update();
      });
      group.topics.push({...topic, input: checkbox.input});
      group.rows.append(checkbox.row);
    }
    const rows = byId('topic-choices');
    rows.replaceChildren();
    if (savedExclusions.size) rows.append(rules);
    for (const group of groups.values()) {
      rows.append(group.container);
      group.update();
    }
    text('no-topic-choices', tr('Waiting for topics to appear.'));
    show('no-topic-choices', groups.size === 0 && savedExclusions.size === 0);
  }

  function makeTopicGroup(key, name) {
    const label = key === null ? tr('Other saved topics') : name || tr('(empty first level)');
    const container = node('div', '', 'topic-branch');
    const details = node('details', '');
    const rows = node('div', '', 'topic-choice-grid');
    const topics = [];
    const control = key === null ? null : topicCheckbox(
      tr('Hide branch {topic}', {topic: label}), (checked) => {
        if (checked) hiddenBranches.set(key, name);
        else hiddenBranches.delete(key);
        update();
      });
    if (control) {
      control.row.classList.add('branch-checkbox');
      control.row.lastElementChild.classList.add('visually-hidden');
      container.append(control.row);
    }
    const summary = node('summary', label, 'topic-value');
    const empty = node('p', tr('Waiting for topics to appear.'), 'subtle');
    details.append(summary, rows, empty);
    container.append(details);

    function update() {
      const branchHidden = hiddenBranches.has(key);
      for (const topic of topics) {
        topic.input.disabled = branchHidden || topic.covered_by.some((rule) => savedExclusions.has(rule));
        topic.input.checked = topic.input.disabled || hiddenTopics.has(topic.key);
      }
      if (control) {
        control.input.checked = branchHidden;
        control.input.indeterminate = !branchHidden && topics.some((topic) => topic.input.checked);
      }
      empty.hidden = topics.length > 0;
    }
    return {container, rows, topics, update};
  }

  async function loadTopicChoices(key, version) {
    byId('topic-choices').replaceChildren();
    text('no-topic-choices', tr('Loading topics…'));
    show('no-topic-choices', true);
    submit.disabled = true;
    try {
      const choices = await api('/api/brokers/' + key + '/topic-choices');
      if (version !== pickerVersion || !dialog.open) return;
      renderTopicChoices(choices);
      submit.disabled = false;
    } catch (error) {
      if (version === pickerVersion && dialog.open) report('form-status', error.message, true);
    }
  }

  function openDialog(broker, mode = broker ? 'filters' : 'add') {
    editing = broker?.id;
    dialogMode = mode;
    const reconnect = mode === 'credentials';
    form.reset();
    form.elements.username.required = reconnect;
    connectionFields.disabled = mode !== 'add';
    show('broker-connection', mode === 'add');
    show('credentials', reconnect);
    show('filter-reset', mode === 'filters');
    show('topic-picker', mode === 'filters');
    show('broker-filters', !reconnect);
    filterFields.open = mode === 'filters';
    text('add-title', tr(reconnect ? 'Enter credentials' : editing ? 'Edit broker filters' : 'Add broker'));
    text('broker-form-context', broker?.name ?? tr('Use the address reachable from this server.'));
    submit.textContent = tr(reconnect ? 'Connect' : editing ? 'Save filters' : 'Start monitoring');
    form.elements.topic_filter.value = broker?.topic_filter ?? '#';
    const version = ++pickerVersion;
    submit.disabled = false;
    report('form-status');
    dialog.showModal();
    if (mode === 'filters') void loadTopicChoices(editing, version);
    if (reconnect) form.elements.username.focus();
    else if (editing) form.elements.topic_filter.focus();
  }
  byId('open-broker').addEventListener('click', () => openDialog());
  byId('edit-broker').addEventListener('click', () => {
    const broker = monitors.find((monitor) => monitor.id === selected);
    if (broker) openDialog(broker);
  });
  byId('connect-broker').addEventListener('click', () => {
    const broker = monitors.find((monitor) => monitor.id === selected);
    if (broker?.needs_credentials) openDialog(broker, 'credentials');
  });
  cancel.addEventListener('click', () => dialog.close());
  dialog.addEventListener('cancel', (event) => {
    if (cancel.disabled) event.preventDefault();
  });
  dialog.addEventListener('close', () => { form.elements.password.value = ''; });
  form.elements.topic_filter.addEventListener('invalid', () => { filterFields.open = true; });
  form.elements.auth.addEventListener('change', () => {
    const enabled = form.elements.auth.value === 'credentials';
    show('credentials', enabled);
    form.elements.username.required = enabled;
    if (!enabled) form.elements.password.value = '';
  });
  form.elements.tls.addEventListener('change', () => {
    const port = form.elements.port;
    if (port.value === '1883' || port.value === '8883') {
      port.value = form.elements.tls.checked ? '8883' : '1883';
    }
  });
  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    if (submit.disabled) return;
    submit.disabled = true;
    cancel.disabled = true;
    report('form-status');
    const values = new FormData(form);
    const body = {topic_filter: values.get('topic_filter')};
    if (dialogMode === 'filters') {
      body.excluded_topics = [...savedExclusions];
      body.hidden_topics = Object.fromEntries(hiddenTopics);
      body.hidden_branches = Object.fromEntries(hiddenBranches);
    }
    if (!editing) {
      Object.assign(body, {
        name: values.get('name'), host: values.get('host'), port: Number(values.get('port')),
        tls: values.has('tls'),
      });
      if (values.get('auth') === 'credentials') {
        body.username = values.get('username');
        body.password = values.get('password');
      }
    }
    try {
      let broker;
      if (dialogMode === 'credentials') {
        broker = await api('/api/brokers/' + editing + '/credentials', {
          method: 'POST',
          body: JSON.stringify({username: values.get('username'), password: values.get('password')}),
        });
      } else {
        const path = editing ? '/api/brokers/' + editing + '/filters' : '/api/brokers';
        const method = editing ? 'PUT' : 'POST';
        broker = await api(path, {method, body: JSON.stringify(body)});
      }
      dialog.close();
      await refresh(broker.id);
    } catch (error) {
      report('form-status', error.message, true);
    } finally {
      submit.disabled = false;
      cancel.disabled = false;
    }
  });

  byId('remove-broker').addEventListener('click', async (event) => {
    const button = event.currentTarget;
    removingBroker = true;
    button.disabled = true;
    try {
      const result = await api('/api/brokers/' + selected, {method: 'DELETE'});
      await refresh();
      byId('open-broker').focus();
      if (result.credentials_removed === false) {
        report('page-status', tr('Broker removed. Its credential store entry could not be checked.'), true);
      }
    } catch (error) {
      report('page-status', error.message, true);
    } finally {
      removingBroker = false;
      button.disabled = !selected;
    }
  });

  async function controlMonitor(action) {
    if (!selected || changingMonitor) return;
    changingMonitor = true;
    toggleMonitor.disabled = restartMonitor.disabled = true;
    try {
      await api('/api/brokers/' + selected + '/monitoring/' + action, {method: 'POST'});
      await refresh();
    } catch (error) {
      report('page-status', error.message, true);
    } finally {
      changingMonitor = false;
      toggleMonitor.disabled = restartMonitor.disabled = false;
    }
  }

  toggleMonitor.addEventListener('click', () => {
    void controlMonitor(toggleMonitor.dataset.paused === 'true' ? 'start' : 'pause');
  });
  restartMonitor.addEventListener('click', () => { void controlMonitor('restart'); });

  filter.addEventListener('input', () => {
    clearTimeout(searchTimer);
    detailVersion += 1;
    searchTimer = setTimeout(refreshDetail, 160);
  });

  function updateVoice({detail: settings}) {
    voiceAction = settings.voice_action;
    voiceCondition = settings.voice_condition;
    if (voiceAction !== 'speak') {
      speech.stop();
      text('voice-status', '');
    }
  }
  document.addEventListener('settings-loaded', updateVoice);
  document.addEventListener('settings-saved', updateVoice);
  void refresh();
})();
