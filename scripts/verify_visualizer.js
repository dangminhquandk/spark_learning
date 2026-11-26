const { spawn } = require('child_process');
const path = require('path');
const { pathToFileURL } = require('url');

async function run() {
  const chromePath = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
  const visualizerUrl = pathToFileURL(
    path.resolve(__dirname, '..', 'docs', 'architecture', 'spark_execution_visualizer.html')
  ).href;
  const args = [
    '--headless=new',
    '--remote-debugging-port=9222',
    '--disable-gpu',
    '--no-sandbox',
    visualizerUrl
  ];
  const chrome = spawn(chromePath, args);

  // Wait for chrome to start
  await new Promise(r => setTimeout(r, 1200));

  let pageWsUrl = null;
  const res = await fetch('http://127.0.0.1:9222/json');
  const tabs = await res.json();
  for (const t of tabs) {
    if (t.url.includes('spark_execution_visualizer.html')) {
      pageWsUrl = t.webSocketDebuggerUrl;
      break;
    }
  }

  if (!pageWsUrl) {
    console.error('Could not find visualizer tab!');
    chrome.kill();
    process.exit(1);
  }

  const ws = new WebSocket(pageWsUrl);
  let msgId = 1;
  const pending = new Map();
  const consoleMessages = [];
  const pageErrors = [];

  ws.addEventListener('message', (event) => {
    const msg = JSON.parse(event.data.toString());
    if (msg.method === 'Console.messageAdded') {
      consoleMessages.push(msg.params.message);
    }
    if (msg.method === 'Runtime.consoleAPICalled') {
      consoleMessages.push({
        type: msg.params.type,
        text: msg.params.args.map(a => a.value || a.description).join(' ')
      });
    }
    if (msg.method === 'Runtime.exceptionThrown') {
      pageErrors.push(msg.params.exceptionDetails);
    }
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) reject(msg.error);
      else resolve(msg.result);
    }
  });

  function send(method, params = {}) {
    return new Promise((resolve, reject) => {
      const id = msgId++;
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ id, method, params }));
    });
  }

  if (ws.readyState !== WebSocket.OPEN) {
    await new Promise(r => ws.addEventListener('open', r));
  }

  await send('Console.enable');
  await send('Runtime.enable');
  await send('Page.enable');

  async function evaluate(expression) {
    const res = await send('Runtime.evaluate', {
      expression,
      returnByValue: true,
      awaitPromise: true
    });
    if (res.exceptionDetails) {
      throw new Error(res.exceptionDetails.text + ' ' + (res.exceptionDetails.exception?.description || ''));
    }
    return res.result ? res.result.value : undefined;
  }

  console.log('--- Initial Load Test ---');
  const title = await evaluate('document.title');
  console.log('Document title:', title);

  const initialPhase = await evaluate('currentPhaseIndex');
  console.log('Initial currentPhaseIndex:', initialPhase);

  const stepperItemsCount = await evaluate('document.querySelectorAll(".step-pill").length');
  console.log('Stepper items count:', stepperItemsCount);

  console.log('--- Testing Stepper Controls ---');
  // Click Next
  await evaluate('nextPhase()');
  let phaseAfterNext = await evaluate('currentPhaseIndex');
  console.log('currentPhaseIndex after nextPhase():', phaseAfterNext);

  // Click Prev
  await evaluate('prevPhase()');
  let phaseAfterPrev = await evaluate('currentPhaseIndex');
  console.log('currentPhaseIndex after prevPhase():', phaseAfterPrev);

  // Jump through all phases and verify AST nodes rendered
  for (let i = 0; i <= 6; i++) {
    await evaluate(`jumpToPhase(${i})`);
    const p = await evaluate('currentPhaseIndex');
    const nodesCount = await evaluate('document.querySelectorAll("#svgCanvas .ast-node-group").length');
    const edgesCount = await evaluate('document.querySelectorAll("#svgCanvas line").length');
    const phaseName = await evaluate('document.getElementById("stageTitle").textContent');
    console.log(`Phase ${p}: "${phaseName.trim()}" -> AST nodes rendered: ${nodesCount}, edges: ${edgesCount}`);
  }

  console.log('--- Testing AST Node Click & Popover ---');
  // Go to Phase 1 and click first node
  await evaluate('jumpToPhase(1)');
  const firstNodeExists = await evaluate('!!document.querySelector(".ast-node-group")');
  console.log('First node exists in Phase 1:', firstNodeExists);
  const clickResult = await evaluate(`(() => {
    const node = document.querySelector(".ast-node-group");
    if (!node) return "no node";
    node.dispatchEvent(new MouseEvent("click", { bubbles: true, clientX: 200, clientY: 200 }));
    const popover = document.getElementById("nodePopover");
    return {
      display: popover.style.display,
      title: document.getElementById("popoverTitle").textContent,
      body: document.getElementById("popoverBody").textContent
    };
  })()`);
  console.log('Node click popover result:', clickResult);

  console.log('--- Testing Tabs Switching ---');
  // Switch to RAM view
  await evaluate('switchTab("ram")');
  let activeTab = await evaluate('activeTab');
  let ramDisplay = await evaluate('document.getElementById("viewRam").style.display');
  console.log('Active tab after switchTab("ram"):', activeTab, 'viewRam display:', ramDisplay);

  // Test row mutation in RAM view
  const mutationAlice = await evaluate(`(() => {
    simulateRowMutation('Alice', 25);
    return {
      val0: document.getElementById('val0')?.textContent,
      val1: document.getElementById('val1')?.textContent
    };
  })()`);
  console.log('Simulate Alice mutation:', mutationAlice);

  const mutationBob = await evaluate(`(() => {
    simulateRowMutation('Bob', 15);
    return {
      val0: document.getElementById('val0')?.textContent,
      val1: document.getElementById('val1')?.textContent
    };
  })()`);
  console.log('Simulate Bob mutation:', mutationBob);

  // Switch to micro-debugger tab
  await evaluate('switchTab("debugger")');
  activeTab = await evaluate('activeTab');
  console.log('Active tab after switchTab("debugger"):', activeTab);

  // Step tuple stream
  const step1 = await evaluate(`(() => {
    stepTupleStream();
    return {
      read: document.getElementById('cntRead')?.textContent,
      passed: document.getElementById('cntPassed')?.textContent,
      dropped: document.getElementById('cntDropped')?.textContent,
      wireFilter: document.getElementById('wireFilter')?.textContent
    };
  })()`);
  console.log('Step tuple stream (Alice):', step1);

  const step2 = await evaluate(`(() => {
    stepTupleStream();
    return {
      read: document.getElementById('cntRead')?.textContent,
      passed: document.getElementById('cntPassed')?.textContent,
      dropped: document.getElementById('cntDropped')?.textContent,
      wireFilter: document.getElementById('wireFilter')?.textContent
    };
  })()`);
  console.log('Step tuple stream (Bob):', step2);

  // Test Add Custom Tuple
  const addCustom = await evaluate(`(() => {
    document.getElementById('customName').value = 'Charlie';
    document.getElementById('customAge').value = '35';
    addCustomTuple();
    return debuggerTuples.length;
  })()`);
  console.log('Total tuples after adding Charlie:', addCustom);

  // Test Modal
  console.log('--- Testing Tungsten Modal ---');
  const modalOpen = await evaluate(`(() => {
    document.getElementById('btnCompare').click();
    return document.getElementById('modalOverlay').style.display;
  })()`);
  console.log('Modal display after btnCompare click:', modalOpen);

  const modalClose = await evaluate(`(() => {
    document.getElementById('modalClose').click();
    return document.getElementById('modalOverlay').style.display;
  })()`);
  console.log('Modal display after modalClose click:', modalClose);

  // Check console messages and page errors
  console.log('--- Errors & Logs ---');
  console.log('Console messages count:', consoleMessages.length);
  if (consoleMessages.length > 0) console.log('Messages:', consoleMessages);
  console.log('Page exceptions count:', pageErrors.length);
  if (pageErrors.length > 0) console.log('Exceptions:', pageErrors);

  ws.close();
  chrome.kill();
  console.log('TEST COMPLETE');
}

run().catch(err => {
  console.error('Test script failed:', err);
  process.exit(1);
});
