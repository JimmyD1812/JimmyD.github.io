/* ============================================================================
   PLAYER VIEW CONTROLLER (?view=player)
   Cinematic live Three.js combat display driven read-only by DM BroadcastChannel
   + localStorage fallback. Rebuilds full scene cleanly on refresh/late open.
   ============================================================================ */
(function (global) {
  'use strict';

  function hpColorForRatio(r) {
    if (r > 0.55) {
      // Green -> Yellow
      const t = (1 - r) / 0.45;
      const R = Math.round(52 + t * 188);
      const G = Math.round(196 - t * 12);
      const B = Math.round(84 - t * 44);
      return `rgb(${R},${G},${B})`;
    } else {
      // Yellow -> Crimson
      const t = Math.max(0, Math.min(1, (0.55 - r) / 0.45));
      const R = Math.round(240 - t * 24);
      const G = Math.round(184 - t * 144);
      const B = Math.round(40 - t * 8);
      return `rgb(${R},${G},${B})`;
    }
  }

  function initPlayerView() {
    const THREE = global.THREE;
    if (!THREE) {
      document.getElementById('playerView').innerHTML =
        '<div style="color:#f4e4c4;padding:48px;text-align:center;font-size:1.3rem;">Three.js failed to load. Check internet connection for CDN.</div>';
      return;
    }

    const canvas = document.getElementById('playerCanvas');
    const renderer = new THREE.WebGLRenderer({ canvas, antialias: true, alpha: false, powerPreference: 'high-performance' });
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    renderer.setSize(window.innerWidth, window.innerHeight);
    renderer.shadowMap.enabled = true;
    renderer.shadowMap.type = THREE.PCFSoftShadowMap;
    if (THREE.ACESFilmicToneMapping) {
      renderer.toneMapping = THREE.ACESFilmicToneMapping;
      renderer.toneMappingExposure = 1.12;
    }

    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(44, window.innerWidth / window.innerHeight, 0.1, 140);
    camera.position.set(0, 4.6, 12.2);
    camera.lookAt(0, 1.4, -0.5);

    const kit = global.ThreeKit.createKit(THREE);
    const envSys = global.EnvSystem.createEnvironmentSystem(THREE, scene);
    envSys.buildEnvironment('dungeon');
    envSys.applyLighting('torchlit');

    let shakeAmp = 0;
    let flashTimer = 0;
    const impactFlashEl = document.getElementById('impactFlash');

    function onCameraEffect(kind, strength) {
      if (kind === 'hit') {
        shakeAmp = Math.max(shakeAmp, 0.34);
        impactFlashEl.className = 'hit';
        flashTimer = 0.24;
        if (global.EBAudio) global.EBAudio.playCue('hit');
      } else if (kind === 'shake') {
        shakeAmp = Math.max(shakeAmp, strength || 0.3);
      } else if (kind === 'lair') {
        shakeAmp = Math.max(shakeAmp, 0.5);
        impactFlashEl.className = 'lair';
        flashTimer = 0.55;
        if (global.EBAudio) global.EBAudio.playCue('lair');
      }
    }

    const animEngine = global.AnimEngine.createAnimEngine(THREE, scene, onCameraEffect);

    // State Tracking
    let latestState = null;
    const spawnedMeta = new Map(); // id -> { data, nameplateEl, hpFillEl, hpGhostEl, lastRatio, modelSig }
    const hudLayer = document.getElementById('monsterHudLayer');
    const bossContainer = document.getElementById('bossBarContainer');
    const bannerEl = document.getElementById('cinematicBanner');
    const spotlightEl = document.getElementById('playerSpotlight');
    const initOverlayEl = document.getElementById('initOverlay');
    const fadeCurtain = document.getElementById('envFadeCurtain');

    let currentEnv = 'dungeon';
    let currentLighting = 'torchlit';
    let currentWeather = 'none';
    let cameraPreset = 'wide';
    let dramaticZoomTarget = null;
    let dramaticZoomTimer = 0;
    let bannerTimer = null;
    let spotlightTimer = null;
    let lastActiveTurnId = null;

    // Camera smooth state
    const camPosTarget = new THREE.Vector3(0, 4.6, 12.2);
    const camLookTarget = new THREE.Vector3(0, 1.4, -0.5);
    const camLookCur = new THREE.Vector3(0, 1.4, -0.5);

    function showCinematicBanner(kicker, title, subtitle, durMs = 3000) {
      document.getElementById('cbKicker').textContent = kicker || '';
      document.getElementById('cbTitle').textContent = title || '';
      document.getElementById('cbSub').textContent = subtitle || '';
      bannerEl.classList.add('show');
      if (bannerTimer) clearTimeout(bannerTimer);
      bannerTimer = setTimeout(() => bannerEl.classList.remove('show'), durMs);
    }

    function computeSlotPosition(index, total) {
      if (total <= 1) return new THREE.Vector3(0, 0, -0.4);
      const maxPerRow = Math.min(total, 5);
      const row = Math.floor(index / maxPerRow);
      const col = index % maxPerRow;
      const inThisRow = Math.min(maxPerRow, total - row * maxPerRow);
      const spacing = Math.min(3.8, 12.5 / Math.max(1, inThisRow));
      const x = (col - (inThisRow - 1) * 0.5) * spacing;
      const z = -0.2 - row * 3.4 - Math.abs(col - (inThisRow - 1) * 0.5) * 0.45;
      return new THREE.Vector3(x, 0, z);
    }

    function buildModelForMonster(m, pngDataUrl) {
      if (pngDataUrl) {
        return animEngine.buildPngToken(pngDataUrl, m.size || 'Medium', m.pngMeta);
      }
      const builder = global.MONSTER_MODELS && global.MONSTER_MODELS[m.modelKey];
      if (builder) {
        try {
          return builder(kit);
        } catch (err) {
          console.error('Model build failed for', m.modelKey, err);
        }
      }
      // Safe sculptural fallback for custom monsters without uploaded PNG yet
      return kit.buildHumanoid({
        name: m.displayName || 'Custom Creature',
        size: m.size || 'Medium',
        skinColor: 0x5c4a6e, armorColor: 0x362a48, clothColor: 0x281c38,
        accentColor: 0xd8a842, eyeColor: 0xffaa22, horns: true, cape: true,
        rightWeapon: 'sword'
      });
    }

    async function ensureMonsterSpawned(m, index, total, isInitialHydrate) {
      const slot = computeSlotPosition(index, total);
      const rotY = Math.atan2(-slot.x * 0.35, 11 - slot.z);

      let resolvedPng = m.pngDataUrl || null;
      if (!resolvedPng && m.pngKey && global.EBStorage) {
        const rec = await global.EBStorage.getPngToken(m.pngKey);
        if (rec && rec.dataUrl) resolvedPng = rec.dataUrl;
      }

      const modelSig = `${m.modelKey}|${m.size}|${resolvedPng ? 'png:' + resolvedPng.length : '3d'}|${JSON.stringify(m.pngMeta || {})}`;
      const existing = spawnedMeta.get(m.id);

      if (existing && existing.modelSig === modelSig) {
        // Update existing actor smoothly
        const actor = animEngine.actors.get(m.id);
        if (actor) {
          actor.targetPos.copy(slot);
          actor.baseRotY = rotY;
          animEngine.setConditions(m.id, m.conditions);
          if (m.isDead && !existing.data.isDead) {
            animEngine.triggerDeath(m.id);
            if (global.EBAudio) global.EBAudio.playCue('death');
          } else if (!m.isDead && existing.data.isDead) {
            animEngine.reviveActor(m.id);
          }
        }
        // Detect HP drop -> flinch + damage chunk!
        if (m.hpRatio < existing.lastRatio - 0.001 && !m.isDead) {
          animEngine.triggerDamage(m.id);
        }
        existing.data = m;
        updateMonsterHpUI(existing, m.hpRatio);
        return;
      }

      // If replacing model (e.g. PNG uploaded/changed or size updated), remove old
      if (existing) {
        animEngine.unregisterActor(m.id);
        if (existing.nameplateEl && existing.nameplateEl.parentNode) {
          existing.nameplateEl.parentNode.removeChild(existing.nameplateEl);
        }
        spawnedMeta.delete(m.id);
      }

      // Spawn fresh monster!
      const root = buildModelForMonster(m, resolvedPng);
      scene.add(root);
      animEngine.registerActor(m.id, root, slot, {
        rotY,
        entrance: m.entrance || 'stalk',
        bossMode: m.bossMode,
        skipEntrance: !!isInitialHydrate
      });
      animEngine.setConditions(m.id, m.conditions);
      if (m.isDead) animEngine.triggerDeath(m.id);

      // Build floating nameplate DOM (strictly NO numbers!)
      const np = document.createElement('div');
      np.className = 'p-nameplate';
      np.dataset.monsterId = m.id;
      np.innerHTML = `
        <div class="p-np-name"></div>
        <div class="hp-track" data-hp-ratio="${m.hpRatio.toFixed(4)}">
          <div class="hp-ghost" style="width:${(m.hpRatio * 100).toFixed(2)}%"></div>
          <div class="hp-fill" style="width:${(m.hpRatio * 100).toFixed(2)}%;background:${hpColorForRatio(m.hpRatio)}"></div>
        </div>
        <div class="p-cond-row"></div>
      `;
      hudLayer.appendChild(np);

      const meta = {
        id: m.id,
        data: m,
        modelSig,
        lastRatio: m.hpRatio,
        nameplateEl: np,
        nameEl: np.querySelector('.p-np-name'),
        hpTrackEl: np.querySelector('.hp-track'),
        hpFillEl: np.querySelector('.hp-fill'),
        hpGhostEl: np.querySelector('.hp-ghost'),
        condRowEl: np.querySelector('.p-cond-row')
      };
      spawnedMeta.set(m.id, meta);
      updateMonsterHpUI(meta, m.hpRatio);

      // Dramatic Reveal Title Card when DM reveals a creature live!
      if (!isInitialHydrate) {
        if (m.bossMode) {
          showCinematicBanner('Apex Threat Revealed', m.displayName, m.bossEpithet || 'A formidable presence shakes the battlefield', 4200);
          dramaticZoomTarget = m.id;
          dramaticZoomTimer = 3.2;
          if (global.EBAudio) global.EBAudio.playCue('reveal');
        } else {
          showCinematicBanner('Creature Emerges', m.displayName, '', 2600);
          if (global.EBAudio) global.EBAudio.playCue('reveal');
        }
      }
    }

    function updateMonsterHpUI(meta, ratio) {
      const clamped = Math.max(0, Math.min(1, ratio));
      const pct = (clamped * 100).toFixed(2) + '%';
      const col = hpColorForRatio(clamped);

      meta.nameEl.textContent = meta.data.displayName;
      meta.hpTrackEl.dataset.hpRatio = clamped.toFixed(4);
      meta.hpFillEl.style.width = pct;
      meta.hpFillEl.style.backgroundColor = col;

      if (clamped < meta.lastRatio) {
        // Keep ghost at previous width briefly, then trigger delayed transition down
        meta.hpGhostEl.style.transition = 'none';
        meta.hpGhostEl.style.width = (meta.lastRatio * 100).toFixed(2) + '%';
        void meta.hpGhostEl.offsetWidth;
        meta.hpGhostEl.style.transition = 'width 0.8s cubic-bezier(0.22, 1, 0.36, 1) 0.42s';
        meta.hpGhostEl.style.width = pct;
      } else {
        meta.hpGhostEl.style.width = pct;
      }

      // Conditions pills
      meta.condRowEl.innerHTML = '';
      (meta.data.conditions || []).forEach(c => {
        const b = document.createElement('span');
        b.className = 'p-cond-badge';
        b.textContent = c;
        meta.condRowEl.appendChild(b);
      });

      meta.nameplateEl.classList.toggle('dead', !!meta.data.isDead);
      // Hide floating nameplate if boss bar is showing at bottom
      meta.nameplateEl.style.display = meta.data.bossMode ? 'none' : 'flex';
      meta.lastRatio = clamped;
    }

    function renderBossBars(displayedMonsters) {
      const bosses = displayedMonsters.filter(m => m.bossMode && !m.isDead);
      const existingIds = new Set(Array.from(bossContainer.children).map(el => el.dataset.bossId));
      const desiredIds = new Set(bosses.map(b => b.id));

      Array.from(bossContainer.children).forEach(el => {
        if (!desiredIds.has(el.dataset.bossId)) el.remove();
      });

      bosses.forEach(b => {
        const ratio = Math.max(0, Math.min(1, b.hpRatio));
        const pct = (ratio * 100).toFixed(2) + '%';
        const col = hpColorForRatio(ratio);
        let card = bossContainer.querySelector(`[data-boss-id="${CSS.escape(b.id)}"]`);
        if (!card) {
          card = document.createElement('div');
          card.className = 'boss-bar-card';
          card.dataset.bossId = b.id;
          card.innerHTML = `
            <div class="boss-title-row">
              <div class="boss-name"></div>
              <div class="boss-epithet"></div>
            </div>
            <div class="hp-track" data-hp-ratio="${ratio.toFixed(4)}">
              <div class="hp-ghost" style="width:${pct}"></div>
              <div class="hp-fill" style="width:${pct};background:${col}"></div>
            </div>
            <div class="p-cond-row" style="margin-top:8px;justify-content:flex-start"></div>
          `;
          bossContainer.appendChild(card);
        }
        card.querySelector('.boss-name').textContent = b.displayName;
        card.querySelector('.boss-epithet').textContent = b.bossEpithet || '';
        const track = card.querySelector('.hp-track');
        const prev = parseFloat(track.dataset.hpRatio || '1');
        track.dataset.hpRatio = ratio.toFixed(4);
        const fill = card.querySelector('.hp-fill');
        const ghost = card.querySelector('.hp-ghost');
        fill.style.width = pct;
        fill.style.backgroundColor = col;
        if (ratio < prev) {
          ghost.style.transition = 'none';
          ghost.style.width = (prev * 100).toFixed(2) + '%';
          void ghost.offsetWidth;
          ghost.style.transition = 'width 0.85s cubic-bezier(0.22, 1, 0.36, 1) 0.42s';
          ghost.style.width = pct;
        } else {
          ghost.style.width = pct;
        }
        const condsEl = card.querySelector('.p-cond-row');
        condsEl.innerHTML = '';
        (b.conditions || []).forEach(c => {
          const span = document.createElement('span');
          span.className = 'p-cond-badge';
          span.textContent = c;
          condsEl.appendChild(span);
        });
      });
    }

    function updateTurnBanner(state) {
      const tb = document.getElementById('turnBanner');
      if (!state || !state.combatActive || !state.turnOrder || state.turnOrder.length === 0) {
        tb.classList.add('hidden-banner');
        spotlightEl.classList.remove('visible');
        envSys.setPlayerSpotlight(false);
        return;
      }

      // Only show PCs and displayed monsters in turn order banner!
      const visibleOrder = state.turnOrder.filter(t => t.kind === 'pc' || t.displayed);
      if (visibleOrder.length === 0) {
        tb.classList.add('hidden-banner');
        return;
      }

      tb.classList.remove('hidden-banner');
      document.getElementById('tbRoundNum').textContent = String(state.round || 1);

      const curIdx = visibleOrder.findIndex(t => t.id === state.activeId);
      const cur = curIdx >= 0 ? visibleOrder[curIdx] : visibleOrder[0];
      const next = visibleOrder.length > 1 ? visibleOrder[(Math.max(0, curIdx) + 1) % visibleOrder.length] : null;

      document.getElementById('tbCurrentName').textContent = cur ? cur.displayName : 'Awaiting Turn';
      document.getElementById('tbNextName').textContent = next ? next.displayName : '—';

      // Highlight active monster nameplate
      spawnedMeta.forEach((meta, id) => {
        meta.nameplateEl.classList.toggle('active-turn', cur && cur.id === id);
      });

      // Player Turn Spotlight Effect!
      if (cur && cur.kind === 'pc') {
        envSys.setPlayerSpotlight(true);
        document.getElementById('spotPlayerName').textContent = cur.displayName;
        if (cur.id !== lastActiveTurnId) {
          spotlightEl.classList.add('visible');
          if (spotlightTimer) clearTimeout(spotlightTimer);
          spotlightTimer = setTimeout(() => spotlightEl.classList.remove('visible'), 3600);
        }
      } else {
        envSys.setPlayerSpotlight(false);
        spotlightEl.classList.remove('visible');
      }
      lastActiveTurnId = cur ? cur.id : null;
    }

    let initialHydrationDone = false;

    async function applyFullState(state) {
      if (!state) return;
      latestState = state;
      const isInitial = !initialHydrationDone;
      initialHydrationDone = true;

      // Environment cross-fade
      const sc = state.scene || {};
      if (sc.environment && sc.environment !== currentEnv) {
        currentEnv = sc.environment;
        if (isInitial) {
          envSys.buildEnvironment(currentEnv);
        } else {
          fadeCurtain.classList.add('active');
          setTimeout(() => {
            envSys.buildEnvironment(currentEnv);
            envSys.applyLighting(currentLighting);
            envSys.setWeather(currentWeather);
            setTimeout(() => fadeCurtain.classList.remove('active'), 120);
          }, 380);
        }
        if (global.EBAudio) global.EBAudio.startEnvironment(currentEnv);
      }
      if (sc.lighting && sc.lighting !== currentLighting) {
        currentLighting = sc.lighting;
        envSys.applyLighting(currentLighting);
      }
      if (sc.weather !== undefined && sc.weather !== currentWeather) {
        currentWeather = sc.weather;
        envSys.setWeather(currentWeather);
      }
      if (sc.cameraPreset) {
        cameraPreset = sc.cameraPreset;
      }

      // Sync Displayed Monsters (scene starts EMPTY when list is empty!)
      const displayed = state.displayedMonsters || [];
      const desiredIds = new Set(displayed.map(m => m.id));

      // Remove monsters hidden or deleted by DM
      Array.from(spawnedMeta.keys()).forEach(id => {
        if (!desiredIds.has(id)) {
          animEngine.unregisterActor(id);
          const meta = spawnedMeta.get(id);
          if (meta && meta.nameplateEl && meta.nameplateEl.parentNode) {
            meta.nameplateEl.parentNode.removeChild(meta.nameplateEl);
          }
          spawnedMeta.delete(id);
        }
      });

      for (let i = 0; i < displayed.length; i++) {
        await ensureMonsterSpawned(displayed[i], i, displayed.length, isInitial);
      }

      renderBossBars(displayed);
      updateTurnBanner(state);
    }

    function resolveStageId(id) {
      if (!id || animEngine.actors.has(id)) return id;
      // Grouped combatant: animate the first still-standing copy
      for (const [copyId, meta] of spawnedMeta) {
        if (copyId.startsWith(id + '#') && !meta.data.isDead) return copyId;
      }
      return id;
    }

    function handleAnimEvent(evt) {
      if (!evt || !evt.kind) return;
      if (evt.monsterId) evt = { ...evt, monsterId: resolveStageId(evt.monsterId) };
      if (evt.kind === 'attack') {
        animEngine.triggerAttack(evt.monsterId, evt.anim, evt.dmg, evt.label);
        if (global.EBAudio) {
          const cue = evt.anim === 'breath' ? 'breath' : (evt.anim === 'spell' || evt.anim === 'ray' ? 'spell' : 'attack');
          global.EBAudio.playCue(cue);
        }
      } else if (evt.kind === 'roar') {
        animEngine.triggerAttack(evt.monsterId, 'roar', 'thunder', 'Roar');
        if (global.EBAudio) global.EBAudio.playCue('roar');
      } else if (evt.kind === 'damage') {
        animEngine.triggerDamage(evt.monsterId);
      } else if (evt.kind === 'die') {
        animEngine.triggerDeath(evt.monsterId);
        if (global.EBAudio) global.EBAudio.playCue('death');
      } else if (evt.kind === 'flee') {
        animEngine.triggerAttack(evt.monsterId, 'flee', 'physical', 'Flee');
      } else if (evt.kind === 'dramatic_zoom') {
        dramaticZoomTarget = evt.monsterId || null;
        dramaticZoomTimer = 3.8;
        if (evt.title) showCinematicBanner('Boss Spotlight', evt.title, evt.epithet || '', 3600);
        if (global.EBAudio) global.EBAudio.playCue('reveal');
      } else if (evt.kind === 'lair_action') {
        onCameraEffect('lair');
        showCinematicBanner(evt.kicker || 'Lair / Legendary Action', evt.title || 'The Battlefield Trembles', evt.subtitle || '', 3200);
      } else if (evt.kind === 'roll_initiative') {
        initOverlayEl.classList.add('show');
        if (global.EBAudio) global.EBAudio.playCue('reveal');
        setTimeout(() => initOverlayEl.classList.remove('show'), 2100);
      }
    }

    // Wire up Live Sync
    const sync = global.EBSync.createSync('player', {
      onFullState: applyFullState,
      onAnimEvent: handleAnimEvent
    });
    sync.requestState();
    setInterval(() => sync.sendPlayerPing(), 2500);

    // Corner Controls: Fullscreen + Mute-by-default WebAudio Ambience
    const fsBtn = document.getElementById('btnPlayerFullscreen');
    if (fsBtn) {
      fsBtn.addEventListener('click', () => {
        if (!document.fullscreenElement) {
          document.documentElement.requestFullscreen().catch(() => {});
        } else {
          document.exitFullscreen().catch(() => {});
        }
      });
    }
    const audioBtn = document.getElementById('btnPlayerAudio');
    if (audioBtn) {
      audioBtn.addEventListener('click', () => {
        const on = global.EBAudio.toggle();
        audioBtn.classList.toggle('active', on);
        audioBtn.querySelector('span').textContent = on ? 'Ambience On' : 'Ambience Muted';
        if (on) global.EBAudio.startEnvironment(currentEnv);
      });
    }

    // Resize handling
    window.addEventListener('resize', () => {
      camera.aspect = window.innerWidth / window.innerHeight;
      camera.updateProjectionMatrix();
      renderer.setSize(window.innerWidth, window.innerHeight);
    });

    // Main Render Loop
    const clock = new THREE.Clock();
    const projVec = new THREE.Vector3();

    function animate() {
      requestAnimationFrame(animate);
      const rawDt = clock.getDelta();
      const dt = Math.min(rawDt, 0.05);
      const elapsed = clock.elapsedTime;

      envSys.update(dt, elapsed);
      // Pass uncapped dt so entrances/attacks finish on wall-clock schedule
      // even at low frame rates or when this window is briefly backgrounded.
      animEngine.update(rawDt, elapsed, camera);

      // Impact vignette decay
      if (flashTimer > 0) {
        flashTimer -= dt;
        if (flashTimer <= 0) impactFlashEl.className = '';
      }

      // Camera Choreography (Dramatic Zoom / Close-up / Orbit / Wide)
      if (dramaticZoomTimer > 0) {
        dramaticZoomTimer -= dt;
        const focusActor = (dramaticZoomTarget && animEngine.actors.get(dramaticZoomTarget)) ||
                           Array.from(animEngine.actors.values())[0];
        if (focusActor) {
          const h = focusActor.rig.height || 2.2;
          camPosTarget.set(focusActor.targetPos.x + Math.sin(elapsed * 0.6) * 0.9, h * 0.72 + 0.5, focusActor.targetPos.z + Math.max(4.2, h * 2.1));
          camLookTarget.set(focusActor.targetPos.x, h * 0.62, focusActor.targetPos.z);
        }
      } else if (cameraPreset === 'closeup') {
        const actId = latestState && latestState.activeId;
        const focusActor = (actId && animEngine.actors.get(actId)) || Array.from(animEngine.actors.values())[0];
        if (focusActor) {
          const h = focusActor.rig.height || 2.0;
          camPosTarget.set(focusActor.targetPos.x, h * 0.75 + 0.9, focusActor.targetPos.z + Math.max(5.2, h * 2.4));
          camLookTarget.set(focusActor.targetPos.x, h * 0.55, focusActor.targetPos.z);
        } else {
          camPosTarget.set(0, 4.2, 10.5);
          camLookTarget.set(0, 1.4, -0.5);
        }
      } else if (cameraPreset === 'orbit') {
        const ang = elapsed * 0.16;
        camPosTarget.set(Math.sin(ang) * 12.2, 5.2, Math.cos(ang) * 12.2);
        camLookTarget.set(0, 1.6, -0.5);
      } else {
        // Wide cinematic establishing frame with gentle breathing sway
        camPosTarget.set(Math.sin(elapsed * 0.22) * 0.8, 4.6 + Math.cos(elapsed * 0.18) * 0.18, 12.2);
        camLookTarget.set(0, 1.5, -0.6);
      }

      camera.position.lerp(camPosTarget, Math.min(1, dt * 3.2));
      camLookCur.lerp(camLookTarget, Math.min(1, dt * 3.8));

      // Apply screen shake
      if (shakeAmp > 0.004) {
        camera.position.x += (Math.random() - 0.5) * shakeAmp;
        camera.position.y += (Math.random() - 0.5) * shakeAmp;
        shakeAmp *= Math.pow(0.06, dt);
      } else {
        shakeAmp = 0;
      }

      camera.lookAt(camLookCur);
      renderer.render(scene, camera);

      // Project 3D monster positions onto 2D HUD nameplates
      spawnedMeta.forEach((meta, id) => {
        if (meta.data.bossMode) return;
        const actor = animEngine.actors.get(id);
        if (!actor || !actor.root.visible) {
          meta.nameplateEl.style.opacity = '0';
          return;
        }
        const topY = (actor.rig.height || 2.0) + 0.45;
        projVec.set(actor.root.position.x, actor.root.position.y + topY, actor.root.position.z);
        projVec.project(camera);
        if (projVec.z > 1) {
          meta.nameplateEl.style.opacity = '0';
          return;
        }
        const sx = (projVec.x * 0.5 + 0.5) * window.innerWidth;
        const sy = (-projVec.y * 0.5 + 0.5) * window.innerHeight;
        meta.nameplateEl.style.opacity = '1';
        meta.nameplateEl.style.left = Math.max(115, Math.min(window.innerWidth - 115, sx)) + 'px';
        meta.nameplateEl.style.top = Math.max(120, Math.min(window.innerHeight - 30, sy)) + 'px';
      });
    }
    animate();

    // Expose debug handle for automated test verification
    global.__PLAYER_STAGE__ = {
      animEngine,
      envSys,
      spawnedMeta,
      getLatestState: () => latestState,
      applyFullState,
      handleAnimEvent
    };
  }

  global.PlayerApp = { initPlayerView };
})(window);
