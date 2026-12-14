/* ============================================================================
   DM VIEW CONTROLLER (Default URL Mode)
   Preserves 100% of original Encounter Builder (party math, 2024 XP budgets,
   407 bestiary search/filter, Codex styling) + full Live Combat Runner,
   reusable PC roster, scene controls, custom homebrew PNG tokens, saved
   encounters, combat log, keyboard shortcuts, and live Player View sync.
   ZERO EMOJIS ANYWHERE.
   ============================================================================ */
(function (global) {
  'use strict';

  const ENTRANCE_OPTIONS = [
    { id: 'stalk',       label: 'Stalk from Fog' },
    { id: 'emerge',      label: 'Emerge from Ground' },
    { id: 'drop',        label: 'Drop from Above' },
    { id: 'burst',       label: 'Burst In' },
    { id: 'materialize', label: 'Materialize' },
    { id: 'fly_in',      label: 'Swoop / Fly In' }
  ];

  const ICONS = {
    x: '<svg width="12" height="12" viewBox="0 0 12 12" aria-hidden="true"><path d="M2 2l8 8M10 2l-8 8" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" fill="none"/></svg>',
    eye: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7-10-7-10-7z"/><circle cx="12" cy="12" r="3"/></svg>',
    eyeOff: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M3 3l18 18M10.5 10.7a3 3 0 0 0 4.2 4.2M9.9 5.2A10.4 10.4 0 0 1 12 5c6 0 10 7 10 7a18.5 18.5 0 0 1-3.1 4.1M6.3 6.3A18.3 18.3 0 0 0 2 12s4 7 10 7a10.2 10.2 0 0 0 3.7-.7"/></svg>',
    skull: '<svg width="16" height="16" viewBox="0 0 24 24" aria-hidden="true"><g fill="currentColor"><circle cx="12" cy="10" r="7.6"/><rect x="7.6" y="14.6" width="8.8" height="5" rx="1.2"/></g><g fill="#f6e2dc"><circle cx="8.9" cy="10.8" r="1.8"/><circle cx="15.1" cy="10.8" r="1.8"/><path d="M12 12.4l1.15 2.3H10.85z"/></g><g stroke="#f6e2dc" stroke-width="1.1"><path d="M10 16v2.6M12 16.2v2.6M14 16v2.6"/></g></svg>',
    sword: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M14.5 17.5L3 6V3h3l11.5 11.5M13 19l6-6M16 16l4 4M19 21l2-2"/></svg>',
    crown: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M3 18h18l-2-10-4.5 4L12 5l-2.5 7L5 8l-2 10z"/></svg>'
  };

  function esc(s) {
    return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }

  function uid(prefix) {
    return (prefix || 'id') + '_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 7);
  }

  function parseCrValue(cr) {
    const s = String(cr || '0').trim();
    if (s.includes('/')) {
      const [a, b] = s.split('/').map(Number);
      return b ? a / b : 0;
    }
    return parseFloat(s) || 0;
  }

  function initDmView() {
    const Storage = global.EBStorage;
    const db = global.monsterDatabase || [];

    // Persisted State
    let currentMode = Storage.get('dm_mode', 'builder'); // 'builder' | 'combat'
    let partyGroups = Storage.get('party_groups', [{ qty: 4, lvl: 5 }]);
    let currentEncounter = new Map(Storage.get('current_encounter', []));
    let customMonsters = Storage.get('custom_monsters', []);
    let savedPartyRoster = Storage.get('pc_roster', [
      { id: 'pc_1', name: 'Aldric', ac: 18, hp: 44, maxHp: 44, initBonus: 1 },
      { id: 'pc_2', name: 'Lyra', ac: 15, hp: 36, maxHp: 36, initBonus: 3 },
      { id: 'pc_3', name: 'Thoren', ac: 16, hp: 48, maxHp: 48, initBonus: 0 },
      { id: 'pc_4', name: 'Vex', ac: 14, hp: 31, maxHp: 31, initBonus: 4 }
    ]);
    let savedEncounters = Storage.get('saved_encounters', []);
    let combatLog = Storage.get('combat_log', []);

    let combatState = Storage.get('combat_state', {
      combatActive: false,
      round: 1,
      activeId: null,
      groupMode: 'individual', // 'individual' | 'grouped'
      combatants: [],
      scene: {
        environment: 'dungeon',
        lighting: 'torchlit',
        weather: 'none',
        cameraPreset: 'wide',
        audioEnabled: false
      }
    });

    let selectedCombatantId = null;
    let pngCache = {}; // key -> { key, dataUrl, scale, yOffset, flipX }
    let lastPlayerPing = 0;
    let playerWinRef = null;

    // Live Sync Engine
    const sync = global.EBSync.createSync('dm', {
      onPlayerRequest: () => {
        lastPlayerPing = Date.now();
        updateSyncBadge();
        broadcastFullState();
      },
      onPlayerPing: () => {
        lastPlayerPing = Date.now();
        updateSyncBadge();
      }
    });

    function updateSyncBadge() {
      const pill = document.getElementById('syncStatusPill');
      if (!pill) return;
      const connected = (Date.now() - lastPlayerPing) < 7500;
      pill.classList.toggle('connected', connected);
      pill.querySelector('.sync-label').textContent = connected ? 'Player Display Linked' : 'Player Display Standby';
    }
    setInterval(updateSyncBadge, 2500);
    setInterval(() => broadcastFullState(), 2500); // Heartbeat so late/refreshed player always catches up

    function persistAll() {
      Storage.set('dm_mode', currentMode);
      Storage.set('party_groups', partyGroups);
      Storage.set('current_encounter', Array.from(currentEncounter.entries()));
      Storage.set('custom_monsters', customMonsters);
      Storage.set('pc_roster', savedPartyRoster);
      Storage.set('saved_encounters', savedEncounters);
      Storage.set('combat_state', combatState);
      Storage.set('combat_log', combatLog.slice(-150));
    }

    function getAllMonsters() {
      return [...customMonsters, ...db];
    }

    function findMonsterByName(name) {
      return customMonsters.find(m => m.Name === name) || global.monsterByName.get(name) || null;
    }

    function addLog(text) {
      const now = new Date();
      const ts = now.toTimeString().slice(0, 8);
      combatLog.push({ ts, text });
      if (combatLog.length > 200) combatLog = combatLog.slice(-200);
      Storage.set('combat_log', combatLog);
      renderCombatLog();
    }

    function broadcastFullState() {
      // Attach PNG metadata & dataUrl for displayed monsters that have a PNG token/override
      const enriched = {
        ...combatState,
        combatants: combatState.combatants.map((c, idx) => {
          const pngRec = c.pngKey ? pngCache[c.pngKey] : null;
          return {
            ...c,
            slotIndex: idx,
            pngDataUrl: (c.displayed && pngRec) ? pngRec.dataUrl : null,
            pngMeta: pngRec ? { scale: pngRec.scale, yOffset: pngRec.yOffset, flipX: pngRec.flipX } : null
          };
        })
      };
      sync.broadcastState(enriched);
    }

    /* ========================================================================
       MODE SWITCHING (Builder vs Run Combat)
       ======================================================================== */
    function setMode(mode) {
      currentMode = mode;
      document.getElementById('builderWorkspace').classList.toggle('hidden', mode !== 'builder');
      document.getElementById('combatWorkspace').classList.toggle('hidden', mode !== 'combat');
      document.getElementById('tabBuilder').classList.toggle('active', mode === 'builder');
      document.getElementById('tabCombat').classList.toggle('active', mode === 'combat');
      persistAll();
      if (mode === 'combat') {
        renderCombatWorkspace();
      }
    }

    document.getElementById('tabBuilder').addEventListener('click', () => setMode('builder'));
    document.getElementById('tabCombat').addEventListener('click', () => setMode('combat'));

    document.getElementById('btnOpenPlayer').addEventListener('click', () => {
      const url = new URL(window.location.href);
      url.searchParams.set('view', 'player');
      playerWinRef = window.open(url.toString(), 'jimmyd_player_display', 'width=1280,height=720');
      setTimeout(() => broadcastFullState(), 600);
    });

    /* ========================================================================
       BUILDER WORKSPACE (100% Preserved Party Math, XP Budgets & Bestiary)
       ======================================================================== */
    function populateCrFilter() {
      const sel = document.getElementById('filterCR');
      const crs = [...new Set(db.map(m => String(m['CR Level']).trim()))]
        .sort((a, b) => parseCrValue(a) - parseCrValue(b));
      crs.forEach(cr => {
        const opt = document.createElement('option');
        opt.value = cr;
        opt.textContent = 'CR ' + cr;
        sel.appendChild(opt);
      });
    }

    function renderPartyGroups() {
      const roster = document.getElementById('partyRoster');
      roster.innerHTML = '';
      if (!partyGroups.length) partyGroups = [{ qty: 4, lvl: 5 }];
      partyGroups.forEach((g, idx) => {
        const row = document.createElement('div');
        row.className = 'roster-row';
        row.innerHTML = `
          <input type="number" class="p-qty" min="1" max="20" value="${g.qty}" aria-label="Player Count">
          <select class="p-lvl" aria-label="Character Level">
            ${Array.from({ length: 20 }, (_, i) => `<option value="${i + 1}" ${i + 1 === g.lvl ? 'selected' : ''}>Level ${i + 1}</option>`).join('')}
          </select>
          <button type="button" class="btn danger-ghost btn-sm" aria-label="Remove tier group" style="padding:7px">${ICONS.x}</button>
        `;
        row.querySelector('.p-qty').addEventListener('change', (e) => {
          partyGroups[idx].qty = Math.max(1, parseInt(e.target.value, 10) || 1);
          calculateEncounter();
        });
        row.querySelector('.p-lvl').addEventListener('change', (e) => {
          partyGroups[idx].lvl = parseInt(e.target.value, 10) || 1;
          calculateEncounter();
        });
        row.querySelector('button').addEventListener('click', () => {
          partyGroups.splice(idx, 1);
          renderPartyGroups();
          calculateEncounter();
        });
        roster.appendChild(row);
      });
    }

    document.getElementById('btnAddPartyRow').addEventListener('click', () => {
      partyGroups.push({ qty: 1, lvl: 1 });
      renderPartyGroups();
      calculateEncounter();
    });

    function calculateEncounter() {
      let totalPartySize = 0;
      const partyThresholds = { low: 0, moderate: 0, high: 0 };

      partyGroups.forEach(g => {
        const count = Math.max(0, parseInt(g.qty, 10) || 0);
        const level = parseInt(g.lvl, 10) || 1;
        totalPartySize += count;
        if (global.XP_THRESHOLD_TABLE[level]) {
          partyThresholds.low += global.XP_THRESHOLD_TABLE[level].low * count;
          partyThresholds.moderate += global.XP_THRESHOLD_TABLE[level].moderate * count;
          partyThresholds.high += global.XP_THRESHOLD_TABLE[level].high * count;
        }
      });

      document.getElementById('tLow').textContent = `${partyThresholds.low.toLocaleString()} XP`;
      document.getElementById('tModerate').textContent = `${partyThresholds.moderate.toLocaleString()} XP`;
      document.getElementById('tHigh').textContent = `${partyThresholds.high.toLocaleString()} XP`;

      let totalMonsterCount = 0;
      let totalEncounterXP = 0;

      currentEncounter.forEach((qty, name) => {
        if (qty <= 0) return;
        const monster = findMonsterByName(name);
        if (monster) {
          totalMonsterCount += qty;
          const crString = String(monster['CR Level']).trim();
          totalEncounterXP += (global.CR_XP_MAP[crString] || 0) * qty;
        }
      });

      document.getElementById('eCount').textContent = totalMonsterCount;
      document.getElementById('eBaseXp').textContent = `${totalEncounterXP.toLocaleString()} XP`;
      document.getElementById('btnClearEncounter').classList.toggle('hidden', totalMonsterCount === 0);

      const gauge = document.getElementById('difficultyGauge');
      gauge.className = 'difficulty-banner';

      if (totalMonsterCount === 0) {
        gauge.textContent = 'Empty Encounter';
        gauge.classList.add('diff-trivial');
      } else if (totalPartySize === 0) {
        gauge.textContent = 'No Party Configured';
        gauge.classList.add('diff-trivial');
      } else if (totalEncounterXP < partyThresholds.low) {
        gauge.textContent = 'Trivial Challenge';
        gauge.classList.add('diff-trivial');
      } else if (totalEncounterXP < partyThresholds.moderate) {
        gauge.textContent = 'Low Difficulty';
        gauge.classList.add('diff-low');
      } else if (totalEncounterXP < partyThresholds.high) {
        gauge.textContent = 'Moderate Difficulty';
        gauge.classList.add('diff-moderate');
      } else {
        gauge.innerHTML = `${ICONS.skull}<span>High Difficulty</span>${ICONS.skull}`;
        gauge.classList.add('diff-high');
      }

      renderActiveQueue();
      persistAll();
    }

    function modifyEncounterQuantity(name, delta) {
      const cur = currentEncounter.get(name) || 0;
      const next = cur + delta;
      if (next <= 0) currentEncounter.delete(name);
      else currentEncounter.set(name, next);
      calculateEncounter();
    }

    function clearEncounter() {
      currentEncounter.clear();
      calculateEncounter();
    }
    document.getElementById('btnClearEncounter').addEventListener('click', clearEncounter);

    function renderActiveQueue() {
      const container = document.getElementById('encounterStream');
      container.innerHTML = '';

      if (currentEncounter.size === 0) {
        container.innerHTML = '<div class="empty-state">No threats assigned. Use the Bestiary menu on the right to build encounters.</div>';
        return;
      }

      currentEncounter.forEach((qty, name) => {
        const monster = findMonsterByName(name);
        if (!monster) return;
        const crString = String(monster['CR Level'] || '0').trim();
        const xpItemTotal = (global.CR_XP_MAP[crString] || 0) * qty;

        const row = document.createElement('div');
        row.className = 'encounter-item';
        row.innerHTML = `
          <div class="item-meta">
            <span class="item-name">${esc(name)}${monster.isCustom ? ' <span class="c-kind-tag">Custom</span>' : ''}</span>
            <span class="item-sub">AC ${monster.AC} &middot; HP ${monster.HP} &middot; ${esc(monster.size || 'Medium')} ${esc(monster.type || '')} &middot; Combined: ${xpItemTotal.toLocaleString()} XP</span>
          </div>
          <div class="qty-controls">
            <button type="button" class="qty-btn btn-dec" aria-label="Decrease quantity">-</button>
            <div class="qty-val">${qty}</div>
            <button type="button" class="qty-btn btn-inc" aria-label="Increase quantity">+</button>
          </div>`;
        row.querySelector('.btn-dec').addEventListener('click', () => modifyEncounterQuantity(name, -1));
        row.querySelector('.btn-inc').addEventListener('click', () => modifyEncounterQuantity(name, 1));
        container.appendChild(row);
      });
    }

    function renderCatalog() {
      const stream = document.getElementById('catalogStream');
      const searchVal = document.getElementById('searchName').value.toLowerCase().trim();
      const crVal = document.getElementById('filterCR').value;
      const habitatVal = document.getElementById('searchHabitat').value.toLowerCase().trim();
      const all = getAllMonsters();

      const filtered = all.filter(m => {
        const matchesName = !searchVal || m.Name.toLowerCase().includes(searchVal);
        const matchesCR = !crVal || String(m['CR Level']).trim() === crVal;
        const matchesHabitat = !habitatVal || (m.Habitat && m.Habitat.toLowerCase().includes(habitatVal));
        return matchesName && matchesCR && matchesHabitat;
      });

      const dbEl = document.getElementById('dbStatus');
      dbEl.textContent = filtered.length === all.length
        ? `Compendium Indexed: ${db.length}${customMonsters.length ? ' (+' + customMonsters.length + ' Custom)' : ''}`
        : `Showing ${filtered.length} / ${all.length}`;

      if (filtered.length === 0) {
        stream.innerHTML = '<div class="empty-state">No monsters match your catalog filters.</div>';
        return;
      }

      stream.innerHTML = '';
      const frag = document.createDocumentFragment();
      filtered.forEach(m => {
        const crString = String(m['CR Level'] || '0').trim();
        const baseXP = global.CR_XP_MAP[crString] || 0;
        const hasPng = !!(pngCache['monster:' + m.Name]);
        const row = document.createElement('div');
        row.className = 'monster-row';
        row.innerHTML = `
          <div class="monster-line">
            <span class="monster-title">${esc(m.Name)}${m.isCustom ? ' <span class="c-kind-tag">Custom</span>' : ''}${hasPng ? ' <span class="c-kind-tag pc">PNG</span>' : ''}</span>
            <span class="monster-cr-badge">CR ${esc(m['CR Level'])}</span>
          </div>
          <div class="monster-stats">
            <span>AC: <strong>${m.AC || '-'}</strong></span>
            <span>HP: <strong>${m.HP || '-'}</strong></span>
            <span>Value: <strong>${baseXP.toLocaleString()} XP</strong></span>
            <span>${esc(m.size || 'Medium')} ${esc(m.type || '')}</span>
          </div>
          <div class="monster-line">
            <span class="tag-chip" title="${esc(m.Habitat || 'Any')}">${esc(m.Habitat || 'Any')}</span>
            <div style="display:flex;gap:5px">
              ${m.isCustom ? '<button type="button" class="btn btn-xs danger-ghost btn-del-custom">Delete</button>' : ''}
              <button type="button" class="btn btn-sm accent btn-add-enc">+ Add</button>
            </div>
          </div>`;
        row.querySelector('.btn-add-enc').addEventListener('click', () => modifyEncounterQuantity(m.Name, 1));
        const delBtn = row.querySelector('.btn-del-custom');
        if (delBtn) {
          delBtn.addEventListener('click', () => {
            customMonsters = customMonsters.filter(cm => cm.Name !== m.Name);
            currentEncounter.delete(m.Name);
            Storage.deletePngToken('monster:' + m.Name);
            delete pngCache['monster:' + m.Name];
            calculateEncounter();
            renderCatalog();
          });
        }
        frag.appendChild(row);
      });
      stream.appendChild(frag);
    }

    document.getElementById('searchName').addEventListener('input', renderCatalog);
    document.getElementById('filterCR').addEventListener('change', renderCatalog);
    document.getElementById('searchHabitat').addEventListener('input', renderCatalog);

    /* ========================================================================
       LOAD ENCOUNTER INTO COMBAT (Grouped or Individual)
       ======================================================================== */
    function makeMonsterCombatant(monster, labelName, qtyMultiplier = 1) {
      const key = 'monster:' + monster.Name;
      return {
        id: uid('mon'),
        kind: 'monster',
        name: labelName || monster.Name,
        baseName: monster.Name,
        modelKey: monster.Name,
        size: monster.size || 'Medium',
        type: monster.type || 'Monstrosity',
        ac: monster.AC || 12,
        groupCount: qtyMultiplier,
        hp: (monster.HP || 10) * qtyMultiplier,
        maxHp: (monster.HP || 10) * qtyMultiplier,
        init: 10 + (monster.init || 0),
        initBonus: monster.init || 0,
        displayed: false, // Scene starts EMPTY until DM reveals!
        hideName: false,
        bossMode: false,
        bossEpithet: '',
        entrance: monster.entrance || 'stalk',
        conditions: [],
        isDead: false,
        isCustom: !!monster.isCustom,
        pngKey: pngCache[key] ? key : null,
        actions: Array.isArray(monster.actions) && monster.actions.length
          ? monster.actions.map(a => ({ ...a }))
          : [{ name: 'Strike', anim: 'claw', dmg: 'physical' }]
      };
    }

    function launchEncounterIntoCombat(grouped) {
      combatState.groupMode = grouped ? 'grouped' : 'individual';
      const newCombatants = [];

      // Add saved PCs first
      savedPartyRoster.forEach(pc => {
        newCombatants.push({
          id: uid('pc'),
          kind: 'pc',
          name: pc.name,
          ac: pc.ac || 15,
          hp: pc.hp != null ? pc.hp : '',
          maxHp: pc.maxHp != null ? pc.maxHp : '',
          init: 10 + (pc.initBonus || 0),
          initBonus: pc.initBonus || 0,
          displayed: true,
          conditions: [],
          isDead: false
        });
      });

      // Add encounter monsters (grouped or individual)
      currentEncounter.forEach((qty, name) => {
        const m = findMonsterByName(name);
        if (!m || qty <= 0) return;
        if (grouped && qty > 1) {
          newCombatants.push(makeMonsterCombatant(m, `${m.Name} (x${qty})`, qty));
        } else {
          for (let i = 0; i < qty; i++) {
            const lbl = qty > 1 ? `${m.Name} ${i + 1}` : m.Name;
            newCombatants.push(makeMonsterCombatant(m, lbl, 1));
          }
        }
      });

      combatState.combatants = newCombatants;
      combatState.round = 1;
      combatState.combatActive = true;
      sortInitiative();
      combatState.activeId = combatState.combatants[0] ? combatState.combatants[0].id : null;
      selectedCombatantId = (combatState.combatants.find(c => c.kind === 'monster') || combatState.combatants[0] || {}).id || null;

      addLog(`Loaded encounter into Combat (${grouped ? 'Grouped' : 'Individual'}, ${newCombatants.length} combatants).`);
      persistAll();
      broadcastFullState();
      setMode('combat');
    }

    document.getElementById('btnLaunchIndividual').addEventListener('click', () => launchEncounterIntoCombat(false));
    document.getElementById('btnLaunchGrouped').addEventListener('click', () => launchEncounterIntoCombat(true));

    /* ========================================================================
       COMBAT TRACKER CONTROLS
       ======================================================================== */
    function sortInitiative() {
      combatState.combatants.sort((a, b) => (Number(b.init) || 0) - (Number(a.init) || 0));
    }

    function rollAllInitiative() {
      combatState.combatants.forEach(c => {
        const roll = Math.floor(Math.random() * 20) + 1;
        c.init = roll + (Number(c.initBonus) || 0);
      });
      sortInitiative();
      combatState.round = 1;
      combatState.combatActive = true;
      combatState.activeId = combatState.combatants[0] ? combatState.combatants[0].id : null;
      sync.broadcastEvent({ kind: 'roll_initiative' });
      addLog('Rolled initiative for all combatants. Round 1 begins.');
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    }

    function advanceTurn(dir) {
      const alive = combatState.combatants.filter(c => !c.isDead);
      if (!alive.length) return;
      combatState.combatActive = true;
      let idx = alive.findIndex(c => c.id === combatState.activeId);
      if (idx < 0) idx = 0;
      else idx += dir;
      if (idx >= alive.length) {
        idx = 0;
        combatState.round = (combatState.round || 1) + 1;
        addLog(`--- Round ${combatState.round} ---`);
      } else if (idx < 0) {
        idx = alive.length - 1;
        combatState.round = Math.max(1, (combatState.round || 1) - 1);
      }
      const next = alive[idx];
      combatState.activeId = next.id;
      if (next.kind === 'monster') selectedCombatantId = next.id;
      addLog(`Turn: ${next.name}`);
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    }

    function delayCombatant(id) {
      const idx = combatState.combatants.findIndex(c => c.id === id);
      if (idx < 0 || idx >= combatState.combatants.length - 1) return;
      const item = combatState.combatants[idx];
      const next = combatState.combatants[idx + 1];
      combatState.combatants[idx] = next;
      combatState.combatants[idx + 1] = item;
      item.init = Math.min(item.init, next.init);
      if (combatState.activeId === id) combatState.activeId = next.id;
      addLog(`${item.name} delays turn behind ${next.name}.`);
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    }

    function revealHideAll(show) {
      combatState.combatants.forEach(c => {
        if (c.kind === 'monster') c.displayed = show;
      });
      addLog(show ? 'Revealed all monsters to Player Display.' : 'Hid all monsters from Player Display.');
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    }

    document.getElementById('btnRollInit').addEventListener('click', rollAllInitiative);
    document.getElementById('btnPrevTurn').addEventListener('click', () => advanceTurn(-1));
    document.getElementById('btnNextTurn').addEventListener('click', () => advanceTurn(1));
    document.getElementById('btnRevealAll').addEventListener('click', () => revealHideAll(true));
    document.getElementById('btnHideAll').addEventListener('click', () => revealHideAll(false));

    document.getElementById('btnLairFlash').addEventListener('click', () => {
      const sel = combatState.combatants.find(c => c.id === selectedCombatantId);
      const title = sel && sel.kind === 'monster' ? `${sel.hideName ? 'Unknown Threat' : sel.name}` : 'Lair Action';
      sync.broadcastEvent({ kind: 'lair_action', kicker: 'Lair / Legendary Action', title, subtitle: 'The battlefield shifts with sudden malice' });
      addLog(`Triggered Lair / Legendary Action (${title}).`);
    });

    // Mid-fight Add Monster select + button
    function populateMidFightSelect() {
      const sel = document.getElementById('midFightMonsterSelect');
      if (!sel) return;
      const prev = sel.value;
      sel.innerHTML = '';
      getAllMonsters().forEach(m => {
        const o = document.createElement('option');
        o.value = m.Name;
        o.textContent = `${m.Name} (CR ${m['CR Level']})`;
        sel.appendChild(o);
      });
      if (prev) sel.value = prev;
    }

    document.getElementById('btnAddMidFight').addEventListener('click', () => {
      const name = document.getElementById('midFightMonsterSelect').value;
      const m = findMonsterByName(name);
      if (!m) return;
      const c = makeMonsterCombatant(m, m.Name, 1);
      c.init = Math.floor(Math.random() * 20) + 1 + (c.initBonus || 0);
      combatState.combatants.push(c);
      sortInitiative();
      selectedCombatantId = c.id;
      addLog(`Added ${c.name} mid-fight (Init ${c.init}).`);
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    });

    document.getElementById('btnAddPcMidFight').addEventListener('click', () => {
      const pcName = prompt('Player Character Name:', 'Hero');
      if (!pcName || !pcName.trim()) return;
      const pc = {
        id: uid('pc'),
        kind: 'pc',
        name: pcName.trim(),
        ac: 15,
        hp: 30,
        maxHp: 30,
        init: Math.floor(Math.random() * 20) + 1,
        initBonus: 2,
        displayed: true,
        conditions: [],
        isDead: false
      };
      combatState.combatants.push(pc);
      sortInitiative();
      addLog(`Added PC ${pc.name} mid-fight.`);
      persistAll();
      broadcastFullState();
      renderCombatWorkspace();
    });

    /* ========================================================================
       RENDER COMBAT WORKSPACE (Initiative List + Stage Card + Scene Controls)
       ======================================================================== */
    function renderCombatWorkspace() {
      document.getElementById('dmRoundNum').textContent = `Round ${combatState.round || 1}`;
      populateMidFightSelect();
      renderInitiativeList();
      renderSelectedStageCard();
      renderSceneControls();
      renderCombatLog();
    }

    function renderInitiativeList() {
      const list = document.getElementById('initiativeList');
      list.innerHTML = '';

      if (!combatState.combatants.length) {
        list.innerHTML = '<div class="empty-state">No combatants in tracker yet. Build an encounter and click "Run Combat", or add combatants below.</div>';
        return;
      }

      combatState.combatants.forEach((c) => {
        const row = document.createElement('div');
        row.className = 'combatant-row' +
          (c.kind === 'pc' ? ' kind-pc' : '') +
          (c.id === combatState.activeId ? ' active-turn' : '') +
          (c.id === selectedCombatantId ? ' is-selected' : '') +
          (c.isDead ? ' is-dead' : '');

        const hpStr = c.kind === 'monster'
          ? `HP ${c.hp}/${c.maxHp}`
          : (c.hp !== '' && c.hp != null ? `HP ${c.hp}` : '');

        row.innerHTML = `
          <div class="c-row-top">
            <input type="number" class="c-init-input" value="${c.init}" title="Initiative">
            <button type="button" class="c-name-btn">
              <span class="c-kind-tag ${c.kind === 'pc' ? 'pc' : ''}">${c.kind === 'pc' ? 'PC' : 'MON'}</span>
              <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(c.name)}</span>
            </button>
            <div style="display:flex;gap:4px">
              ${c.kind === 'monster'
                ? `<button type="button" class="btn btn-xs ${c.displayed ? 'ok' : ''} btn-disp" title="Toggle Display in Player View">${c.displayed ? ICONS.eye : ICONS.eyeOff}</button>`
                : ''}
              <button type="button" class="btn btn-xs danger-ghost btn-rem" title="Remove Combatant">${ICONS.x}</button>
            </div>
          </div>
          <div class="c-mini-stats">
            <span>AC <strong>${c.ac || '-'}</strong></span>
            ${hpStr ? `<span><strong>${hpStr}</strong></span>` : ''}
            ${c.bossMode ? '<span class="c-kind-tag">Boss</span>' : ''}
            ${c.conditions && c.conditions.length ? `<span>${esc(c.conditions.join(', '))}</span>` : ''}
            ${c.isDead ? '<span style="color:var(--err-ink);font-weight:700">DEFEATED</span>' : ''}
          </div>
          <div class="c-row-actions">
            <button type="button" class="btn btn-xs btn-set-act">Active</button>
            <button type="button" class="btn btn-xs btn-delay">Delay</button>
            <button type="button" class="btn btn-xs btn-skip">Skip</button>
            ${c.kind === 'pc' ? '<button type="button" class="btn btn-xs btn-edit-pc">Edit</button>' : ''}
          </div>
        `;

        row.querySelector('.c-init-input').addEventListener('change', (e) => {
          c.init = parseInt(e.target.value, 10) || 0;
          sortInitiative();
          persistAll();
          broadcastFullState();
          renderInitiativeList();
        });
        row.querySelector('.c-name-btn').addEventListener('click', () => {
          selectedCombatantId = c.id;
          renderCombatWorkspace();
        });
        const dispBtn = row.querySelector('.btn-disp');
        if (dispBtn) {
          dispBtn.addEventListener('click', () => {
            c.displayed = !c.displayed;
            addLog(`${c.displayed ? 'Revealed' : 'Hid'} ${c.name} in Player View.`);
            persistAll();
            broadcastFullState();
            renderCombatWorkspace();
          });
        }
        row.querySelector('.btn-rem').addEventListener('click', () => {
          combatState.combatants = combatState.combatants.filter(x => x.id !== c.id);
          if (combatState.activeId === c.id) combatState.activeId = combatState.combatants[0] ? combatState.combatants[0].id : null;
          if (selectedCombatantId === c.id) selectedCombatantId = combatState.combatants[0] ? combatState.combatants[0].id : null;
          addLog(`Removed ${c.name} from combat.`);
          persistAll();
          broadcastFullState();
          renderCombatWorkspace();
        });
        row.querySelector('.btn-set-act').addEventListener('click', () => {
          combatState.activeId = c.id;
          combatState.combatActive = true;
          selectedCombatantId = c.id;
          addLog(`Set active turn to ${c.name}.`);
          persistAll();
          broadcastFullState();
          renderCombatWorkspace();
        });
        row.querySelector('.btn-delay').addEventListener('click', () => delayCombatant(c.id));
        row.querySelector('.btn-skip').addEventListener('click', () => {
          if (combatState.activeId === c.id) advanceTurn(1);
          else addLog(`Skipped ${c.name}.`);
        });
        const editPcBtn = row.querySelector('.btn-edit-pc');
        if (editPcBtn) {
          editPcBtn.addEventListener('click', () => {
            const newName = prompt('PC Name:', c.name);
            if (newName && newName.trim()) c.name = newName.trim();
            const newAc = prompt('AC:', c.ac);
            if (newAc != null && newAc !== '') c.ac = parseInt(newAc, 10) || c.ac;
            const newHp = prompt('Current HP (leave blank for optional):', c.hp != null ? c.hp : '');
            if (newHp !== null) c.hp = newHp === '' ? '' : (parseInt(newHp, 10) || 0);
            persistAll();
            broadcastFullState();
            renderCombatWorkspace();
          });
        }

        list.appendChild(row);
      });
    }

    function renderSelectedStageCard() {
      const container = document.getElementById('stageInspectorBody');
      const target = combatState.combatants.find(c => c.id === selectedCombatantId)
        || combatState.combatants.find(c => c.id === combatState.activeId)
        || combatState.combatants[0];

      if (!target) {
        container.innerHTML = '<div class="empty-state">Select any monster or player in the turn tracker to control HP, conditions, actions, reveals, and PNG token overrides.</div>';
        return;
      }

      if (target.kind === 'pc') {
        container.innerHTML = `
          <div class="stage-card">
            <div class="stage-card-head">
              <div>
                <div class="stage-monster-name">${esc(target.name)}</div>
                <div class="stage-monster-sub">Player Character &middot; Initiative ${target.init}</div>
              </div>
              <button type="button" class="btn accent btn-sm" id="btnSpotPc">Spotlight on Player Display</button>
            </div>
            <div class="form-grid-3">
              <label class="field-label">Name<input type="text" id="pcEditName" value="${esc(target.name)}"></label>
              <label class="field-label">AC<input type="number" id="pcEditAc" value="${target.ac || 15}"></label>
              <label class="field-label">HP (Optional)<input type="text" id="pcEditHp" value="${target.hp != null ? esc(target.hp) : ''}"></label>
            </div>
          </div>`;
        container.querySelector('#pcEditName').addEventListener('change', (e) => { target.name = e.target.value.trim() || target.name; persistAll(); broadcastFullState(); renderInitiativeList(); });
        container.querySelector('#pcEditAc').addEventListener('change', (e) => { target.ac = parseInt(e.target.value, 10) || 10; persistAll(); renderInitiativeList(); });
        container.querySelector('#pcEditHp').addEventListener('change', (e) => { target.hp = e.target.value.trim(); persistAll(); renderInitiativeList(); });
        container.querySelector('#btnSpotPc').addEventListener('click', () => {
          combatState.activeId = target.id;
          combatState.combatActive = true;
          persistAll();
          broadcastFullState();
          renderCombatWorkspace();
        });
        return;
      }

      // Monster Full Stage Card
      const ratio = target.maxHp > 0 ? Math.max(0, Math.min(1, target.hp / target.maxHp)) : 0;
      const barCol = ratio > 0.55 ? '#2d5a30' : (ratio > 0.25 ? '#c48a14' : '#9c2b1b');
      const pngKey = target.pngKey || ('monster:' + target.baseName);
      const pngRec = target.pngKey ? pngCache[target.pngKey] : null;

      container.innerHTML = `
        <div class="stage-card">
          <div class="stage-card-head">
            <div>
              <div class="stage-monster-name">${esc(target.name)}</div>
              <div class="stage-monster-sub">${esc(target.size)} ${esc(target.type)} &middot; AC ${target.ac} &middot; ${pngRec ? 'PNG Standee Active' : '3D Procedural Model'}</div>
            </div>
            <div style="display:flex;gap:6px;flex-wrap:wrap">
              <button type="button" class="btn btn-sm ${target.displayed ? 'ok' : 'accent'}" id="btnCardDisp">
                ${target.displayed ? ICONS.eye + ' Displayed' : ICONS.eyeOff + ' Hidden (Click to Reveal)'}
              </button>
              <button type="button" class="btn btn-sm warn" id="btnCardBossZoom">${ICONS.crown} Boss Zoom</button>
            </div>
          </div>

          <!-- HP & Damage/Heal -->
          <div class="dm-hp-box">
            <div style="display:flex;justify-content:space-between;align-items:center">
              <span class="sub-label">Hit Points (DM Eyes Only)</span>
              <strong style="font-family:var(--label);font-size:.95rem;color:var(--titlered)">${target.hp} / ${target.maxHp} HP (${Math.round(ratio * 100)}%)</strong>
            </div>
            <div class="dm-hp-bar-wrap"><div class="dm-hp-bar-fill" style="width:${(ratio * 100).toFixed(1)}%;background:${barCol}"></div></div>
            <div class="dm-hp-controls">
              <input type="number" id="hpDeltaInput" value="10" min="1" aria-label="HP Change Amount">
              <button type="button" class="btn btn-sm accent" id="btnDealDmg">- Damage</button>
              <button type="button" class="btn btn-sm ok" id="btnHealHp">+ Heal</button>
              <button type="button" class="btn btn-sm" id="btnSetHp">Set HP</button>
              <button type="button" class="btn btn-sm ${target.isDead ? 'warn' : 'danger-ghost'}" id="btnToggleDead">${target.isDead ? 'Revive' : 'Defeated'}</button>
            </div>
          </div>

          <!-- Stat-Block Actions & Generic Stage Animations -->
          <div>
            <div class="sub-label" style="margin-bottom:6px">Stat-Block Attacks &amp; Animations (Keys 1-9 for Active Monster)</div>
            <div class="attack-grid" id="cardAttackGrid"></div>
            <div class="attack-grid" style="margin-top:6px">
              <button type="button" class="btn btn-xs" id="btnActRoar">Roar / Intimidate</button>
              <button type="button" class="btn btn-xs" id="btnActFlinch">Take Damage Flinch</button>
              <button type="button" class="btn btn-xs" id="btnActDie">Play Death</button>
              <button type="button" class="btn btn-xs" id="btnActFlee">Flee</button>
            </div>
          </div>

          <!-- Display Settings: Hide Name, Boss Mode, Epithet, Entrance Style -->
          <div class="toggle-grid">
            <label class="codex-check"><input type="checkbox" id="chkHideName" ${target.hideName ? 'checked' : ''}> Hide Name ("Unknown Creature")</label>
            <label class="codex-check"><input type="checkbox" id="chkBossMode" ${target.bossMode ? 'checked' : ''}> Boss Mode (Wide Bottom Bar)</label>
          </div>
          <div class="form-grid-2">
            <label class="field-label">Boss Epithet / Title Card
              <input type="text" id="inpBossEpithet" placeholder="e.g. Vharess, the Ashen Wing" value="${esc(target.bossEpithet || '')}">
            </label>
            <label class="field-label">Entrance Style
              <select id="selEntrance">
                ${ENTRANCE_OPTIONS.map(o => `<option value="${o.id}" ${o.id === target.entrance ? 'selected' : ''}>${o.label}</option>`).join('')}
              </select>
            </label>
          </div>

          <!-- 5e Conditions -->
          <div>
            <div class="sub-label" style="margin-bottom:6px">5e Conditions</div>
            <div class="cond-grid" id="cardCondGrid"></div>
          </div>

          <!-- PNG Token Upload / Model Override -->
          <div>
            <div class="sub-label" style="margin-bottom:6px">PNG Token / 3D Model Override (Drag, Pick, or Ctrl+V Paste)</div>
            <div class="png-dropzone" id="cardPngDropzone">
              <div class="png-preview-box" id="cardPngPreview">
                ${pngRec ? `<img src="${pngRec.dataUrl}" alt="PNG Preview" style="transform:scaleX(${pngRec.flipX ? -1 : 1})">` : '<span style="font-size:.7rem;color:var(--muted);text-align:center;padding:4px">3D Model Active</span>'}
              </div>
              <div style="flex:1;display:flex;flex-direction:column;gap:6px">
                <div style="display:flex;gap:6px;flex-wrap:wrap">
                  <label class="btn btn-xs accent" style="margin:0">Upload PNG<input type="file" id="cardPngFile" accept="image/png,image/webp,image/gif" style="display:none"></label>
                  ${pngRec ? '<button type="button" class="btn btn-xs danger-ghost" id="btnRemovePng">Revert to 3D Model</button>' : ''}
                  ${pngRec ? `<label class="codex-check" style="padding:2px 7px;font-size:.74rem"><input type="checkbox" id="chkPngFlip" ${pngRec.flipX ? 'checked' : ''}> Flip Horizontal</label>` : ''}
                </div>
                ${pngRec ? `
                  <div class="png-sliders">
                    <label class="slider-row">Scale / Height (${(pngRec.scale || 1).toFixed(2)}x)<input type="range" id="rngPngScale" min="0.4" max="2.5" step="0.05" value="${pngRec.scale || 1}"></label>
                    <label class="slider-row">Vertical Offset (${(pngRec.yOffset || 0).toFixed(2)})<input type="range" id="rngPngOffset" min="-1.0" max="2.0" step="0.05" value="${pngRec.yOffset || 0}"></label>
                  </div>
                ` : '<div style="font-family:var(--label);font-size:.74rem;color:var(--muted)">Drop a transparent PNG here or paste from clipboard to override with a 3D standee token.</div>'}
              </div>
            </div>
          </div>
        </div>
      `;

      // Bind Attack Buttons
      const atkGrid = container.querySelector('#cardAttackGrid');
      (target.actions || []).forEach((act, idx) => {
        const b = document.createElement('button');
        b.type = 'button';
        b.className = 'atk-btn';
        b.innerHTML = `<span class="atk-key">${idx + 1}</span><span>${esc(act.name)}</span>`;
        b.addEventListener('click', () => playMonsterAttack(target, act));
        atkGrid.appendChild(b);
      });

      container.querySelector('#btnActRoar').addEventListener('click', () => {
        sync.broadcastEvent({ kind: 'roar', monsterId: target.id });
        addLog(`${target.name} roars menacingly.`);
      });
      container.querySelector('#btnActFlinch').addEventListener('click', () => {
        sync.broadcastEvent({ kind: 'damage', monsterId: target.id });
      });
      container.querySelector('#btnActDie').addEventListener('click', () => {
        target.hp = 0; target.isDead = true;
        sync.broadcastEvent({ kind: 'die', monsterId: target.id });
        addLog(`${target.name} collapses and dissolves into ash.`);
        persistAll(); broadcastFullState(); renderCombatWorkspace();
      });
      container.querySelector('#btnActFlee').addEventListener('click', () => {
        sync.broadcastEvent({ kind: 'flee', monsterId: target.id });
        addLog(`${target.name} flees the battlefield!`);
      });

      // Bind Display & Boss Zoom
      container.querySelector('#btnCardDisp').addEventListener('click', () => {
        target.displayed = !target.displayed;
        addLog(`${target.displayed ? 'Revealed' : 'Hid'} ${target.name} in Player View.`);
        persistAll(); broadcastFullState(); renderCombatWorkspace();
      });
      container.querySelector('#btnCardBossZoom').addEventListener('click', () => {
        if (!target.displayed) target.displayed = true;
        persistAll(); broadcastFullState();
        sync.broadcastEvent({
          kind: 'dramatic_zoom',
          monsterId: target.id,
          title: target.hideName ? 'Unknown Creature' : target.name,
          epithet: target.bossEpithet || ''
        });
        addLog(`Triggered Dramatic Boss Zoom on ${target.name}.`);
      });

      // Bind HP controls
      const hpInput = container.querySelector('#hpDeltaInput');
      container.querySelector('#btnDealDmg').addEventListener('click', () => {
        const amt = Math.max(0, parseInt(hpInput.value, 10) || 0);
        target.hp = Math.max(0, target.hp - amt);
        if (target.hp === 0) target.isDead = true;
        addLog(`${target.name} takes ${amt} damage (${target.hp}/${target.maxHp} HP).`);
        persistAll(); broadcastFullState();
        if (target.hp > 0) sync.broadcastEvent({ kind: 'damage', monsterId: target.id });
        renderCombatWorkspace();
      });
      container.querySelector('#btnHealHp').addEventListener('click', () => {
        const amt = Math.max(0, parseInt(hpInput.value, 10) || 0);
        target.hp = Math.min(target.maxHp, target.hp + amt);
        if (target.hp > 0) target.isDead = false;
        addLog(`${target.name} heals ${amt} HP (${target.hp}/${target.maxHp} HP).`);
        persistAll(); broadcastFullState(); renderCombatWorkspace();
      });
      container.querySelector('#btnSetHp').addEventListener('click', () => {
        const v = prompt(`Set exact HP for ${target.name} (Max ${target.maxHp}):`, target.hp);
        if (v == null || v === '') return;
        target.hp = Math.max(0, Math.min(target.maxHp, parseInt(v, 10) || 0));
        target.isDead = target.hp === 0;
        persistAll(); broadcastFullState(); renderCombatWorkspace();
      });
      container.querySelector('#btnToggleDead').addEventListener('click', () => {
        target.isDead = !target.isDead;
        if (target.isDead) {
          target.hp = 0;
          sync.broadcastEvent({ kind: 'die', monsterId: target.id });
          addLog(`${target.name} marked Defeated.`);
        } else {
          if (target.hp === 0) target.hp = Math.max(1, Math.round(target.maxHp * 0.25));
          addLog(`${target.name} revived (${target.hp}/${target.maxHp} HP).`);
        }
        persistAll(); broadcastFullState(); renderCombatWorkspace();
      });

      // Bind toggles & dropdowns
      container.querySelector('#chkHideName').addEventListener('change', (e) => {
        target.hideName = e.target.checked; persistAll(); broadcastFullState();
      });
      container.querySelector('#chkBossMode').addEventListener('change', (e) => {
        target.bossMode = e.target.checked; persistAll(); broadcastFullState(); renderInitiativeList();
      });
      container.querySelector('#inpBossEpithet').addEventListener('change', (e) => {
        target.bossEpithet = e.target.value.trim(); persistAll(); broadcastFullState();
      });
      container.querySelector('#selEntrance').addEventListener('change', (e) => {
        target.entrance = e.target.value; persistAll(); broadcastFullState();
      });

      // Bind 5e Conditions
      const condGrid = container.querySelector('#cardCondGrid');
      global.CONDITIONS_5E.forEach(c => {
        const btn = document.createElement('button');
        btn.type = 'button';
        const active = (target.conditions || []).includes(c.id);
        btn.className = 'cond-chip' + (active ? ' active' : '');
        btn.textContent = c.label;
        btn.addEventListener('click', () => {
          const set = new Set(target.conditions || []);
          if (set.has(c.id)) set.delete(c.id); else set.add(c.id);
          target.conditions = Array.from(set);
          addLog(`${target.name} conditions: ${target.conditions.join(', ') || 'None'}.`);
          persistAll(); broadcastFullState(); renderCombatWorkspace();
        });
        condGrid.appendChild(btn);
      });

      // Bind PNG Upload / Drag-Drop / Sliders
      const dz = container.querySelector('#cardPngDropzone');
      const fileInp = container.querySelector('#cardPngFile');
      const handlePngFile = (file) => {
        if (!file || !file.type.startsWith('image/')) return;
        const reader = new FileReader();
        reader.onload = async () => {
          const rec = await Storage.savePngToken(pngKey, {
            dataUrl: reader.result,
            scale: (pngRec && pngRec.scale) || 1.0,
            yOffset: (pngRec && pngRec.yOffset) || 0,
            flipX: (pngRec && pngRec.flipX) || false
          });
          pngCache[pngKey] = rec;
          target.pngKey = pngKey;
          addLog(`Uploaded PNG token for ${target.name}.`);
          persistAll(); broadcastFullState(); renderCombatWorkspace(); renderCatalog();
        };
        reader.readAsDataURL(file);
      };
      fileInp.addEventListener('change', (e) => handlePngFile(e.target.files[0]));
      dz.addEventListener('dragover', (e) => { e.preventDefault(); dz.classList.add('dragover'); });
      dz.addEventListener('dragleave', () => dz.classList.remove('dragover'));
      dz.addEventListener('drop', (e) => { e.preventDefault(); dz.classList.remove('dragover'); handlePngFile(e.dataTransfer.files[0]); });

      const remPngBtn = container.querySelector('#btnRemovePng');
      if (remPngBtn) {
        remPngBtn.addEventListener('click', async () => {
          await Storage.deletePngToken(pngKey);
          delete pngCache[pngKey];
          target.pngKey = null;
          persistAll(); broadcastFullState(); renderCombatWorkspace(); renderCatalog();
        });
      }
      const scaleRng = container.querySelector('#rngPngScale');
      if (scaleRng) {
        scaleRng.addEventListener('input', async (e) => {
          pngRec.scale = parseFloat(e.target.value);
          await Storage.savePngToken(pngKey, pngRec);
          broadcastFullState();
        });
      }
      const offRng = container.querySelector('#rngPngOffset');
      if (offRng) {
        offRng.addEventListener('input', async (e) => {
          pngRec.yOffset = parseFloat(e.target.value);
          await Storage.savePngToken(pngKey, pngRec);
          broadcastFullState();
        });
      }
      const flipChk = container.querySelector('#chkPngFlip');
      if (flipChk) {
        flipChk.addEventListener('change', async (e) => {
          pngRec.flipX = e.target.checked;
          await Storage.savePngToken(pngKey, pngRec);
          broadcastFullState(); renderSelectedStageCard();
        });
      }
    }

    function playMonsterAttack(monster, action) {
      if (!monster.displayed) {
        monster.displayed = true;
        persistAll();
        broadcastFullState();
      }
      sync.broadcastEvent({
        kind: 'attack',
        monsterId: monster.id,
        anim: action.anim,
        dmg: action.dmg,
        label: action.name
      });
      addLog(`${monster.name} uses ${action.name}.`);
    }

    /* ========================================================================
       SCENE CONTROLS (Environments, Camera, Lighting, Weather)
       ======================================================================== */
    function renderSceneControls() {
      const envGrid = document.getElementById('dmEnvGrid');
      envGrid.innerHTML = '';
      global.EnvSystem.ENVIRONMENTS.forEach(ev => {
        const b = document.createElement('button');
        b.type = 'button';
        b.className = 'env-btn' + (combatState.scene.environment === ev.id ? ' active' : '');
        b.textContent = ev.label;
        b.addEventListener('click', () => {
          combatState.scene.environment = ev.id;
          addLog(`Environment changed to ${ev.label}.`);
          persistAll(); broadcastFullState(); renderSceneControls();
        });
        envGrid.appendChild(b);
      });

      const bindPills = (containerId, options, field) => {
        const el = document.getElementById(containerId);
        el.innerHTML = '';
        options.forEach(([val, lbl]) => {
          const b = document.createElement('button');
          b.type = 'button';
          b.className = 'pill-opt' + (combatState.scene[field] === val ? ' active' : '');
          b.textContent = lbl;
          b.addEventListener('click', () => {
            combatState.scene[field] = val;
            persistAll(); broadcastFullState(); renderSceneControls();
          });
          el.appendChild(b);
        });
      };

      bindPills('dmCameraPills', [['wide', 'Wide'], ['closeup', 'Close-Up'], ['orbit', 'Slow Orbit']], 'cameraPreset');
      bindPills('dmLightPills', [['day', 'Day'], ['dusk', 'Dusk'], ['night', 'Night'], ['torchlit', 'Torchlit']], 'lighting');
      bindPills('dmWeatherPills', [['none', 'Clear'], ['rain', 'Rain'], ['fog', 'Fog'], ['snow', 'Snow'], ['embers', 'Embers']], 'weather');
    }

    /* ========================================================================
       COMBAT LOG & TEXT EXPORT
       ======================================================================== */
    function renderCombatLog() {
      const box = document.getElementById('dmCombatLog');
      if (!box) return;
      if (!combatLog.length) {
        box.innerHTML = '<div style="color:var(--muted);font-style:italic">Combat chronicle awaits first action...</div>';
        return;
      }
      box.innerHTML = combatLog.slice().reverse().map(e =>
        `<div class="log-entry"><span class="log-time">[${esc(e.ts)}]</span>${esc(e.text)}</div>`
      ).join('');
    }

    document.getElementById('btnExportLog').addEventListener('click', () => {
      const txt = combatLog.map(e => `[${e.ts}] ${e.text}`).join('\n');
      const blob = new Blob([txt || 'No combat events logged.'], { type: 'text/plain;charset=utf-8' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = `combat-log-${new Date().toISOString().slice(0, 10)}.txt`;
      a.click();
    });
    document.getElementById('btnClearLog').addEventListener('click', () => {
      combatLog = [];
      Storage.set('combat_log', []);
      renderCombatLog();
    });

    /* ========================================================================
       MODALS: REUSABLE PARTY ROSTER, CUSTOM / HOMEBREW MONSTER, SAVED ENCOUNTERS
       ======================================================================== */
    function openModal(id) { document.getElementById(id).classList.add('open'); }
    function closeModal(id) { document.getElementById(id).classList.remove('open'); }

    document.querySelectorAll('[data-close-modal]').forEach(btn => {
      btn.addEventListener('click', () => closeModal(btn.dataset.closeModal));
    });

    // 1. Reusable Party Roster Modal
    function renderPcRosterModal() {
      const list = document.getElementById('pcRosterModalList');
      list.innerHTML = '';
      savedPartyRoster.forEach((pc, idx) => {
        const row = document.createElement('div');
        row.style.cssText = 'display:grid;grid-template-columns:1.5fr 64px 64px 64px 34px;gap:6px;align-items:center';
        row.innerHTML = `
          <input type="text" value="${esc(pc.name)}" placeholder="Character Name">
          <input type="number" value="${pc.ac || 15}" title="AC" placeholder="AC">
          <input type="number" value="${pc.hp != null ? pc.hp : ''}" title="HP (optional)" placeholder="HP">
          <input type="number" value="${pc.initBonus || 0}" title="Init Bonus" placeholder="Init">
          <button type="button" class="btn danger-ghost btn-sm" style="padding:7px">${ICONS.x}</button>
        `;
        const inputs = row.querySelectorAll('input');
        inputs[0].addEventListener('change', (e) => { pc.name = e.target.value.trim() || 'Hero'; persistAll(); });
        inputs[1].addEventListener('change', (e) => { pc.ac = parseInt(e.target.value, 10) || 10; persistAll(); });
        inputs[2].addEventListener('change', (e) => { pc.hp = e.target.value === '' ? '' : (parseInt(e.target.value, 10) || 0); pc.maxHp = pc.hp; persistAll(); });
        inputs[3].addEventListener('change', (e) => { pc.initBonus = parseInt(e.target.value, 10) || 0; persistAll(); });
        row.querySelector('button').addEventListener('click', () => { savedPartyRoster.splice(idx, 1); persistAll(); renderPcRosterModal(); });
        list.appendChild(row);
      });
    }

    document.getElementById('btnOpenPcRoster').addEventListener('click', () => { renderPcRosterModal(); openModal('modalPcRoster'); });
    document.getElementById('btnAddSavedPc').addEventListener('click', () => {
      savedPartyRoster.push({ id: uid('pc'), name: 'New Hero', ac: 15, hp: 30, maxHp: 30, initBonus: 2 });
      persistAll(); renderPcRosterModal();
    });

    // 2. Custom / Homebrew Monster Creator Modal (with PNG Upload + Drag/Drop + Clipboard Paste + Live Preview!)
    let draftCustomPng = null;
    let draftCustomScale = 1.0, draftCustomOffset = 0, draftCustomFlip = false;

    function updateCustomPngPreview() {
      const box = document.getElementById('customPngPreview');
      if (draftCustomPng) {
        box.innerHTML = `<img src="${draftCustomPng}" alt="Custom Token Preview" style="transform:scaleX(${draftCustomFlip ? -1 : 1})">`;
      } else {
        box.innerHTML = '<span style="font-size:.7rem;color:var(--muted);text-align:center">No PNG yet</span>';
      }
    }

    function readCustomPng(file) {
      if (!file || !file.type.startsWith('image/')) return;
      const reader = new FileReader();
      reader.onload = () => { draftCustomPng = reader.result; updateCustomPngPreview(); };
      reader.readAsDataURL(file);
    }

    document.getElementById('btnOpenCustomModal').addEventListener('click', () => {
      draftCustomPng = null; draftCustomScale = 1.0; draftCustomOffset = 0; draftCustomFlip = false;
      document.getElementById('cmName').value = '';
      document.getElementById('cmCR').value = '3';
      document.getElementById('cmAC').value = '15';
      document.getElementById('cmHP').value = '65';
      document.getElementById('cmSize').value = 'Medium';
      document.getElementById('cmType').value = 'Monstrosity';
      document.getElementById('cmActions').value = 'Claw Strike|claw|physical\nFire Breath|breath|fire';
      document.getElementById('cmScale').value = '1';
      document.getElementById('cmOffset').value = '0';
      document.getElementById('cmFlip').checked = false;
      updateCustomPngPreview();
      openModal('modalCustomMonster');
    });

    document.getElementById('cmPngFile').addEventListener('change', (e) => readCustomPng(e.target.files[0]));
    const cmDrop = document.getElementById('cmDropzone');
    cmDrop.addEventListener('dragover', (e) => { e.preventDefault(); cmDrop.classList.add('dragover'); });
    cmDrop.addEventListener('dragleave', () => cmDrop.classList.remove('dragover'));
    cmDrop.addEventListener('drop', (e) => { e.preventDefault(); cmDrop.classList.remove('dragover'); readCustomPng(e.dataTransfer.files[0]); });
    document.getElementById('cmScale').addEventListener('input', (e) => { draftCustomScale = parseFloat(e.target.value); });
    document.getElementById('cmOffset').addEventListener('input', (e) => { draftCustomOffset = parseFloat(e.target.value); });
    document.getElementById('cmFlip').addEventListener('change', (e) => { draftCustomFlip = e.target.checked; updateCustomPngPreview(); });

    document.getElementById('btnSaveCustomMonster').addEventListener('click', async () => {
      const name = document.getElementById('cmName').value.trim();
      if (!name) { alert('Please enter a monster name.'); return; }
      const rawActs = document.getElementById('cmActions').value.split('\n').map(l => l.trim()).filter(Boolean);
      const actions = rawActs.map(line => {
        const [aname, anim, dmg] = line.split('|').map(s => (s || '').trim());
        return { name: aname || 'Attack', anim: anim || 'claw', dmg: dmg || 'physical' };
      });
      const entry = {
        Name: name,
        'CR Level': document.getElementById('cmCR').value.trim() || '1',
        Habitat: 'Custom / Homebrew',
        Treasure: 'Any',
        AC: parseInt(document.getElementById('cmAC').value, 10) || 14,
        HP: parseInt(document.getElementById('cmHP').value, 10) || 45,
        size: document.getElementById('cmSize').value || 'Medium',
        type: document.getElementById('cmType').value || 'Monstrosity',
        entrance: 'stalk',
        init: 1,
        isCustom: true,
        actions: actions.length ? actions : [{ name: 'Strike', anim: 'claw', dmg: 'physical' }]
      };

      const pngKey = 'monster:' + name;
      if (draftCustomPng) {
        const rec = await Storage.savePngToken(pngKey, {
          dataUrl: draftCustomPng,
          scale: draftCustomScale,
          yOffset: draftCustomOffset,
          flipX: draftCustomFlip
        });
        pngCache[pngKey] = rec;
      }

      customMonsters = customMonsters.filter(m => m.Name !== name);
      customMonsters.unshift(entry);
      currentEncounter.set(name, (currentEncounter.get(name) || 0) + 1);
      addLog(`Created custom homebrew monster: ${name}.`);
      persistAll();
      calculateEncounter();
      renderCatalog();
      populateMidFightSelect();
      closeModal('modalCustomMonster');
    });

    // Global Clipboard Paste support for PNGs (works in Custom Modal OR Selected Monster Card!)
    window.addEventListener('paste', async (e) => {
      const items = (e.clipboardData && e.clipboardData.items) || [];
      for (const item of items) {
        if (item.type && item.type.startsWith('image/')) {
          const file = item.getAsFile();
          if (!file) continue;
          if (document.getElementById('modalCustomMonster').classList.contains('open')) {
            readCustomPng(file);
            return;
          }
          if (currentMode === 'combat' && selectedCombatantId) {
            const target = combatState.combatants.find(c => c.id === selectedCombatantId && c.kind === 'monster');
            if (target) {
              const reader = new FileReader();
              reader.onload = async () => {
                const pngKey = 'monster:' + target.baseName;
                const rec = await Storage.savePngToken(pngKey, { dataUrl: reader.result, scale: 1, yOffset: 0, flipX: false });
                pngCache[pngKey] = rec;
                target.pngKey = pngKey;
                addLog(`Pasted PNG token from clipboard for ${target.name}.`);
                persistAll(); broadcastFullState(); renderCombatWorkspace();
              };
              reader.readAsDataURL(file);
            }
          }
        }
      }
    });

    // 3. Saved Named Encounters Modal (Monsters + Environment + Party together)
    function renderSavedEncountersModal() {
      const list = document.getElementById('savedEncList');
      list.innerHTML = '';
      if (!savedEncounters.length) {
        list.innerHTML = '<div class="empty-state">No saved encounters yet. Enter a name above to preserve your current encounter, party, and scene.</div>';
        return;
      }
      savedEncounters.forEach((se, idx) => {
        const row = document.createElement('div');
        row.className = 'encounter-item';
        const monCount = (se.encounter || []).reduce((s, [, q]) => s + q, 0);
        row.innerHTML = `
          <div class="item-meta">
            <span class="item-name">${esc(se.name)}</span>
            <span class="item-sub">${monCount} monsters &middot; Env: ${esc((se.scene && se.scene.environment) || 'dungeon')} &middot; Saved ${new Date(se.savedAt).toLocaleDateString()}</span>
          </div>
          <div style="display:flex;gap:6px">
            <button type="button" class="btn btn-sm accent btn-load-se">Load</button>
            <button type="button" class="btn btn-sm danger-ghost btn-del-se">${ICONS.x}</button>
          </div>`;
        row.querySelector('.btn-load-se').addEventListener('click', () => {
          currentEncounter = new Map(se.encounter || []);
          if (se.partyGroups) partyGroups = se.partyGroups;
          if (se.scene) combatState.scene = { ...combatState.scene, ...se.scene };
          renderPartyGroups();
          calculateEncounter();
          persistAll();
          broadcastFullState();
          addLog(`Loaded saved encounter "${se.name}".`);
          closeModal('modalSavedEncounters');
        });
        row.querySelector('.btn-del-se').addEventListener('click', () => {
          savedEncounters.splice(idx, 1);
          persistAll();
          renderSavedEncountersModal();
        });
        list.appendChild(row);
      });
    }

    document.getElementById('btnOpenSavedEnc').addEventListener('click', () => {
      renderSavedEncountersModal();
      openModal('modalSavedEncounters');
    });
    document.getElementById('btnSaveCurrentEnc').addEventListener('click', () => {
      const nm = document.getElementById('inpSaveEncName').value.trim();
      if (!nm) { alert('Enter an encounter name.'); return; }
      savedEncounters.unshift({
        id: uid('enc'),
        name: nm,
        encounter: Array.from(currentEncounter.entries()),
        partyGroups: JSON.parse(JSON.stringify(partyGroups)),
        scene: { ...combatState.scene },
        savedAt: Date.now()
      });
      document.getElementById('inpSaveEncName').value = '';
      persistAll();
      renderSavedEncountersModal();
    });

    /* ========================================================================
       KEYBOARD SHORTCUTS (Space = Next Turn, 1-9 = Active Monster's Attacks)
       ======================================================================== */
    window.addEventListener('keydown', (e) => {
      if (currentMode !== 'combat') return;
      const tag = (e.target && e.target.tagName || '').toLowerCase();
      if (tag === 'input' || tag === 'textarea' || tag === 'select') return;
      if (document.querySelector('.codex-modal.open')) return;

      if (e.code === 'Space') {
        e.preventDefault();
        advanceTurn(1);
      } else if (e.key >= '1' && e.key <= '9') {
        const idx = parseInt(e.key, 10) - 1;
        const active = combatState.combatants.find(c => c.id === combatState.activeId && c.kind === 'monster')
          || combatState.combatants.find(c => c.id === selectedCombatantId && c.kind === 'monster');
        if (active && active.actions && active.actions[idx]) {
          e.preventDefault();
          playMonsterAttack(active, active.actions[idx]);
        }
      }
    });

    /* ========================================================================
       INITIAL HYDRATION (Load IndexedDB PNGs, Render Builder & Sync)
       ======================================================================== */
    populateCrFilter();
    renderPartyGroups();
    calculateEncounter();
    renderCatalog();
    setMode(currentMode);

    Storage.getAllPngTokens().then(map => {
      pngCache = map || {};
      renderCatalog();
      if (currentMode === 'combat') renderCombatWorkspace();
      broadcastFullState();
    });

    // Expose debug handle for automated test verification
    global.__DM_APP__ = {
      getCombatState: () => combatState,
      getCurrentEncounter: () => currentEncounter,
      setMode,
      modifyEncounterQuantity,
      launchEncounterIntoCombat,
      advanceTurn,
      broadcastFullState,
      revealHideAll,
      playMonsterAttack,
      sync
    };
  }

  global.DmApp = { initDmView };
})(window);
