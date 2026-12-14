/* ============================================================================
   MODEL GALLERY CONTROLLER (?view=gallery)
   Pass 2 Upgrade:
   - Renders all 407 procedural 3D monster models using a single shared offscreen
     WebGL thumbnail renderer with 3-point + rim studio lighting.
   - Full live interactive 3D stage inspector with stat-block attack, roar,
     flinch, condition & death previews.
   - Comprehensive 407-Model + 8-Environment Audit reporting:
     median/max triangles, median/max meshes, over-budget counts (>6k, >10k,
     >60 meshes), shared texture cache verification, top-heavy monster list,
     and per-environment WebGL draw-call counts!
   ============================================================================ */
(function (global) {
  'use strict';

  function parseCr(cr) {
    const s = String(cr || '0').trim();
    if (s.includes('/')) {
      const [a, b] = s.split('/').map(Number);
      return b ? a / b : 0;
    }
    return parseFloat(s) || 0;
  }

  function median(arr) {
    if (!arr.length) return 0;
    const s = arr.slice().sort((a, b) => a - b);
    const mid = Math.floor(s.length / 2);
    return s.length % 2 ? s[mid] : Math.round((s[mid - 1] + s[mid]) / 2);
  }

  function countGeometryTriangles(geo) {
    if (!geo || !geo.attributes || !geo.attributes.position) return 0;
    if (geo.index) return Math.floor(geo.index.count / 3);
    return Math.floor(geo.attributes.position.count / 3);
  }

  function initGalleryView() {
    const THREE = global.THREE;
    if (!THREE) return;

    const db = global.monsterDatabase || [];
    const kit = global.ThreeKit.createKit(THREE);

    // Populate Filter Dropdowns
    const typeSel = document.getElementById('galFilterType');
    const crSel = document.getElementById('galFilterCR');
    const sizeSel = document.getElementById('galFilterSize');
    const searchInput = document.getElementById('galSearch');

    const types = [...new Set(db.map(m => m.type))].sort();
    types.forEach(t => {
      const o = document.createElement('option'); o.value = t; o.textContent = t; typeSel.appendChild(o);
    });
    const crs = [...new Set(db.map(m => String(m['CR Level']).trim()))].sort((a, b) => parseCr(a) - parseCr(b));
    crs.forEach(c => {
      const o = document.createElement('option'); o.value = c; o.textContent = 'CR ' + c; crSel.appendChild(o);
    });
    ['Tiny', 'Small', 'Medium', 'Large', 'Huge', 'Gargantuan'].forEach(sz => {
      const o = document.createElement('option'); o.value = sz; o.textContent = sz; sizeSel.appendChild(o);
    });

    // Single Shared Offscreen WebGL Renderer with Studio 3-Point + Rim Lighting
    const thumbW = 280, thumbH = 210;
    const thumbRenderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, preserveDrawingBuffer: true });
    thumbRenderer.setSize(thumbW, thumbH);
    if (THREE.ACESFilmicToneMapping) {
      thumbRenderer.toneMapping = THREE.ACESFilmicToneMapping;
      thumbRenderer.toneMappingExposure = 1.15;
    }
    const thumbScene = new THREE.Scene();
    const thumbCam = new THREE.PerspectiveCamera(36, thumbW / thumbH, 0.1, 100);
    const tHemi = new THREE.HemisphereLight(0xfff4e2, 0x22243a, 1.0);
    const tKey = new THREE.DirectionalLight(0xfff0d6, 1.55);
    tKey.position.set(5.5, 9.5, 8.5);
    const tRim = new THREE.DirectionalLight(0x6ea8ff, 0.95);
    tRim.position.set(-6.5, 5.5, -7.5);
    const tWarmBounce = new THREE.PointLight(0xffaa55, 0.55, 22);
    tWarmBounce.position.set(-4, 2.5, 5);
    thumbScene.add(tHemi, tKey, tRim, tWarmBounce);

    const thumbCache = new Map();

    function renderThumbnailFor(monsterName, targetCanvas) {
      const ctx = targetCanvas.getContext('2d');
      targetCanvas.width = thumbW;
      targetCanvas.height = thumbH;

      const cached = thumbCache.get(monsterName);
      if (cached) {
        const img = new Image();
        img.onload = () => ctx.drawImage(img, 0, 0, thumbW, thumbH);
        img.src = cached;
        return;
      }

      const builder = global.MONSTER_MODELS && global.MONSTER_MODELS[monsterName];
      if (!builder) return;

      const obj = builder(kit);
      thumbScene.add(obj);
      obj.rotation.y = 0.42;
      obj.updateMatrixWorld(true);

      const box = new THREE.Box3().setFromObject(obj);
      const size = new THREE.Vector3();
      const center = new THREE.Vector3();
      box.getSize(size);
      box.getCenter(center);

      const maxDim = Math.max(size.x * 0.90, size.y, size.z * 0.88, 0.35);
      const dist = maxDim * 1.92;
      thumbCam.position.set(center.x + dist * 0.28, center.y + maxDim * 0.20, center.z + dist);
      thumbCam.lookAt(center.x, center.y - maxDim * 0.02, center.z);

      thumbRenderer.render(thumbScene, thumbCam);
      ctx.clearRect(0, 0, thumbW, thumbH);
      ctx.drawImage(thumbRenderer.domElement, 0, 0);
      try {
        thumbCache.set(monsterName, thumbRenderer.domElement.toDataURL('image/png'));
      } catch (_) {}
      thumbScene.remove(obj);
    }

    const io = new IntersectionObserver((entries) => {
      entries.forEach(entry => {
        if (entry.isIntersecting) {
          const cv = entry.target;
          if (!cv.dataset.rendered) {
            cv.dataset.rendered = '1';
            renderThumbnailFor(cv.dataset.monsterName, cv);
          }
          io.unobserve(cv);
        }
      });
    }, { rootMargin: '180px' });

    const gridEl = document.getElementById('galGrid');
    const countEl = document.getElementById('galCount');

    function renderGrid() {
      const normQ = (s) => s.toLowerCase().replace(/[\u2018\u2019\u2032]/g, "'");
      const q = normQ(searchInput.value).trim();
      const t = typeSel.value;
      const cr = crSel.value;
      const sz = sizeSel.value;

      const filtered = db.filter(m => {
        if (q && !normQ(m.Name).includes(q)) return false;
        if (t && m.type !== t) return false;
        if (cr && String(m['CR Level']).trim() !== cr) return false;
        if (sz && m.size !== sz) return false;
        return true;
      });

      const modeledCount = db.filter(m => !!(global.MONSTER_MODELS && global.MONSTER_MODELS[m.Name])).length;
      countEl.textContent = `Showing ${filtered.length} / ${db.length} (${modeledCount}/407 Modeled)`;

      gridEl.innerHTML = '';
      const frag = document.createDocumentFragment();
      filtered.forEach(m => {
        const card = document.createElement('div');
        card.className = 'gal-card';
        card.innerHTML = `
          <div class="gal-thumb-wrap"><canvas data-monster-name="${m.Name.replace(/"/g, '&quot;')}"></canvas></div>
          <div class="gal-card-meta">
            <div class="gal-card-name"></div>
            <div class="gal-card-sub"><span>${m.size} ${m.type}</span><span>CR ${m['CR Level']}</span></div>
          </div>
        `;
        card.querySelector('.gal-card-name').textContent = m.Name;
        card.addEventListener('click', () => openInspector(m));
        const cv = card.querySelector('canvas');
        io.observe(cv);
        frag.appendChild(card);
      });
      gridEl.appendChild(frag);
    }

    searchInput.addEventListener('input', renderGrid);
    typeSel.addEventListener('change', renderGrid);
    crSel.addEventListener('change', renderGrid);
    sizeSel.addEventListener('change', renderGrid);

    /* ---- Interactive 3D Stage Inspector ---- */
    const modal = document.getElementById('galModal');
    const stageCanvas = document.getElementById('galStageCanvas');
    let inspRenderer = null, inspScene = null, inspCam = null, inspAnim = null, inspEnv = null;
    let inspOrbitYaw = 0.35, inspOrbitPitch = 0.25, inspOrbitDist = 5.5;
    let dragging = false, lastX = 0, lastY = 0;
    let currentMonster = null;
    let currentConds = new Set();
    let manualStepMode = false;

    function ensureInspectorStage() {
      if (inspRenderer) return;
      inspRenderer = new THREE.WebGLRenderer({ canvas: stageCanvas, antialias: true, preserveDrawingBuffer: true });
      inspRenderer.shadowMap.enabled = true;
      if (THREE.ACESFilmicToneMapping) {
        inspRenderer.toneMapping = THREE.ACESFilmicToneMapping;
        inspRenderer.toneMappingExposure = 1.12;
      }
      inspScene = new THREE.Scene();
      inspCam = new THREE.PerspectiveCamera(42, 1.3, 0.1, 120);
      inspEnv = global.EnvSystem.createEnvironmentSystem(THREE, inspScene);
      inspEnv.buildEnvironment('void');
      inspEnv.applyLighting('day');
      inspAnim = global.AnimEngine.createAnimEngine(THREE, inspScene);

      stageCanvas.addEventListener('mousedown', (e) => { dragging = true; lastX = e.clientX; lastY = e.clientY; });
      window.addEventListener('mouseup', () => { dragging = false; });
      window.addEventListener('mousemove', (e) => {
        if (!dragging) return;
        inspOrbitYaw -= (e.clientX - lastX) * 0.01;
        inspOrbitPitch = Math.max(0.05, Math.min(1.1, inspOrbitPitch + (e.clientY - lastY) * 0.008));
        lastX = e.clientX; lastY = e.clientY;
      });
      stageCanvas.addEventListener('wheel', (e) => {
        e.preventDefault();
        inspOrbitDist = Math.max(0.95, Math.min(16, inspOrbitDist + e.deltaY * 0.004));
      }, { passive: false });

      const clock = new THREE.Clock();
      function loop() {
        requestAnimationFrame(loop);
        if (!modal.classList.contains('open') || manualStepMode) return;
        const rect = stageCanvas.parentElement.getBoundingClientRect();
        if (rect.width > 10 && rect.height > 10) {
          inspRenderer.setSize(rect.width, rect.height, false);
          inspCam.aspect = rect.width / rect.height;
          inspCam.updateProjectionMatrix();
        }
        const dt = Math.min(clock.getDelta(), 0.05);
        inspEnv.update(dt, clock.elapsedTime);
        inspAnim.update(dt, clock.elapsedTime, inspCam);

        const actor = inspAnim.actors.get('insp');
        const targetY = (actor && actor.rig && actor.rig.inspCenterY !== undefined)
          ? actor.rig.inspCenterY
          : (actor ? (actor.rig.height || 2.0) * 0.5 : 1.0);
        inspCam.position.set(
          Math.sin(inspOrbitYaw) * Math.cos(inspOrbitPitch) * inspOrbitDist,
          targetY + Math.sin(inspOrbitPitch) * inspOrbitDist,
          Math.cos(inspOrbitYaw) * Math.cos(inspOrbitPitch) * inspOrbitDist
        );
        inspCam.lookAt(0, targetY, 0);
        inspRenderer.render(inspScene, inspCam);
      }
      loop();
    }

    function openInspector(monster) {
      ensureInspectorStage();
      manualStepMode = false;
      currentMonster = monster;
      currentConds.clear();
      inspAnim.unregisterActor('insp');

      const builder = global.MONSTER_MODELS[monster.Name];
      const root = builder(kit);
      inspScene.add(root);
      const actor = inspAnim.registerActor('insp', root, new THREE.Vector3(0, 0, 0), {
        entrance: monster.entrance || 'stalk',
        skipEntrance: true
      });
      // Frame tightly around actual mesh bounding box so Tiny/Small monsters (Pixie, Stirge) read with jewel-like clarity!
      root.updateMatrixWorld(true);
      const bInsp = new THREE.Box3().setFromObject(root);
      const bSize = new THREE.Vector3();
      const bCenter = new THREE.Vector3();
      bInsp.getSize(bSize);
      bInsp.getCenter(bCenter);
      actor.rig.inspCenterY = bCenter.y;
      const bMax = Math.max(bSize.x * 0.90, bSize.y, bSize.z * 0.88, 0.55);
      inspOrbitDist = Math.max(1.45, bMax * 2.05);
      inspOrbitYaw = 0.35;
      inspOrbitPitch = 0.22;

      document.getElementById('galInspName').textContent = monster.Name;
      document.getElementById('galInspTags').textContent = `${monster.size} ${monster.type} | CR ${monster['CR Level']} | AC ${monster.AC} | HP ${monster.HP}`;

      const r = actor.rig;
      const partNames = [];
      ['body', 'head', 'jaw', 'neck', 'leftArm', 'rightArm', 'leftLeg', 'rightLeg', 'leftWing', 'rightWing', 'tail'].forEach(k => {
        if (r[k]) partNames.push(k);
      });
      if (r.extraArms && r.extraArms.length) partNames.push(`extraArms(${r.extraArms.length})`);
      if (r.extraLegs && r.extraLegs.length) partNames.push(`extraLegs(${r.extraLegs.length})`);
      if (r.tentacles && r.tentacles.length) partNames.push(`tentacles(${r.tentacles.length})`);
      if (r.eyestalks && r.eyestalks.length) partNames.push(`eyestalks(${r.eyestalks.length})`);
      if (r.extraHeads && r.extraHeads.length) partNames.push(`extraHeads(${r.extraHeads.length})`);
      let meshCount = 0, triCount = 0;
      root.traverse(o => {
        if (o.isMesh && o.name !== 'ground_shadow') {
          meshCount++;
          triCount += countGeometryTriangles(o.geometry);
        }
      });
      document.getElementById('galPartsBox').textContent =
        `Meshes: ${meshCount} | Tris: ${triCount.toLocaleString()} | Height: ${(r.height || 0).toFixed(2)}u\nParts: ${partNames.join(', ')}`;

      const atkGrid = document.getElementById('galAttackBtns');
      atkGrid.innerHTML = '';
      (monster.actions || []).forEach(act => {
        const b = document.createElement('button');
        b.className = 'gal-btn accent';
        b.textContent = act.name;
        b.onclick = () => {
          if (actor.isDead) inspAnim.reviveActor('insp');
          inspAnim.triggerAttack('insp', act.anim, act.dmg, act.name);
        };
        atkGrid.appendChild(b);
      });

      const reactGrid = document.getElementById('galReactionBtns');
      reactGrid.innerHTML = '';
      [
        ['Replay Entrance', () => {
          inspAnim.unregisterActor('insp');
          const r2 = builder(kit);
          inspScene.add(r2);
          inspAnim.registerActor('insp', r2, new THREE.Vector3(0, 0, 0), { entrance: monster.entrance || 'stalk', skipEntrance: false });
        }],
        ['Roar', () => { inspAnim.reviveActor('insp'); inspAnim.triggerAttack('insp', 'roar', 'thunder', 'Roar'); }],
        ['Damage Flinch', () => inspAnim.triggerDamage('insp')],
        ['Death Dissolve', () => inspAnim.triggerDeath('insp')],
        ['Reset / Revive', () => { currentConds.clear(); inspAnim.setConditions('insp', []); inspAnim.reviveActor('insp'); }]
      ].forEach(([lbl, fn]) => {
        const b = document.createElement('button');
        b.className = 'gal-btn';
        b.textContent = lbl;
        b.onclick = fn;
        reactGrid.appendChild(b);
      });

      const condGrid = document.getElementById('galCondBtns');
      condGrid.innerHTML = '';
      ['Prone', 'Stunned', 'Poisoned', 'Petrified', 'Invisible', 'Restrained', 'Frightened', 'Charmed'].forEach(c => {
        const b = document.createElement('button');
        b.className = 'gal-btn';
        b.textContent = c;
        b.onclick = () => {
          if (currentConds.has(c)) currentConds.delete(c);
          else currentConds.add(c);
          b.classList.toggle('accent', currentConds.has(c));
          inspAnim.setConditions('insp', Array.from(currentConds));
        };
        condGrid.appendChild(b);
      });

      modal.classList.add('open');
    }

    document.getElementById('galCloseModal').addEventListener('click', () => { manualStepMode = false; modal.classList.remove('open'); });
    modal.addEventListener('click', (e) => { if (e.target === modal) { manualStepMode = false; modal.classList.remove('open'); } });

    /* ---- Measure Per-Environment WebGL Draw Calls ---- */
    function auditEnvironments() {
      const envScene = new THREE.Scene();
      const envCam = new THREE.PerspectiveCamera(44, 16 / 9, 0.1, 140);
      envCam.position.set(0, 3.8, 10.5);
      envCam.lookAt(0, 1.8, 0);
      const envSys = global.EnvSystem.createEnvironmentSystem(THREE, envScene);
      const report = {};
      (global.EnvSystem.ENVIRONMENTS || []).forEach(e => {
        envSys.buildEnvironment(e.id);
        envSys.applyLighting('day');
        envSys.update(0.016, 1.0);
        thumbRenderer.info.reset();
        thumbRenderer.render(envScene, envCam);
        const st = envSys.getStats();
        report[e.id] = {
          label: e.label,
          drawCalls: thumbRenderer.info.render.calls,
          triangles: thumbRenderer.info.render.triangles,
          meshes: st.meshes,
          instancedMeshes: st.instancedMeshes,
          cachedTextures: st.cachedTextures
        };
      });
      return report;
    }

    /* ---- Automated 407-Model + 8-Environment Audit Runner ---- */
    function runFullModelAudit() {
      const results = {
        total: db.length,
        modeled: 0,
        meshCounts: [],
        triCounts: [],
        totalMeshes: 0,
        totalTriangles: 0,
        totalVertices: 0,
        medianMeshes: 0,
        maxMeshes: 0,
        maxMeshesName: '',
        medianTriangles: 0,
        maxTriangles: 0,
        maxTrianglesName: '',
        over4kTris: [],
        over6kTris: [],
        over10kTris: [],
        over60Meshes: [],
        topTriangles: [],
        topMeshes: [],
        texturedModels: 0,
        sharedTextures: null,
        broken: [],
        invisible: [],
        grayOnly: [],
        noRig: [],
        duplicateSignatures: [],
        signatures: new Map(),
        environments: {}
      };

      const tmpBox = new THREE.Box3();
      const tmpSize = new THREE.Vector3();
      const perMonster = [];

      db.forEach(m => {
        const builder = global.MONSTER_MODELS && global.MONSTER_MODELS[m.Name];
        if (!builder) {
          results.broken.push(m.Name + ' (missing)');
          return;
        }
        try {
          const obj = builder(kit);
          obj.updateMatrixWorld(true);
          tmpBox.setFromObject(obj);
          tmpBox.getSize(tmpSize);

          let meshes = 0;
          let tris = 0;
          let verts = 0;
          let hasTex = false;
          const colors = new Set();
          const texKinds = new Set();
          obj.traverse(o => {
            if (o.isMesh) {
              meshes++;
              tris += countGeometryTriangles(o.geometry);
              if (o.geometry && o.geometry.attributes && o.geometry.attributes.position) {
                verts += o.geometry.attributes.position.count;
              }
              if (o.material) {
                if (o.material.color) colors.add(o.material.color.getHexString());
                if (o.material.map || o.material.bumpMap) hasTex = true;
                if (o.material.userData && o.material.userData.texKind) texKinds.add(o.material.userData.texKind);
              }
            }
          });

          results.meshCounts.push(meshes);
          results.triCounts.push(tris);
          results.totalMeshes += meshes;
          results.totalTriangles += tris;
          results.totalVertices += verts;
          if (hasTex) results.texturedModels++;
          if (meshes > results.maxMeshes) { results.maxMeshes = meshes; results.maxMeshesName = m.Name; }
          if (tris > results.maxTriangles) { results.maxTriangles = tris; results.maxTrianglesName = m.Name; }
          if (tris > 4000) results.over4kTris.push(`${m.Name} (${tris})`);
          if (tris > 6000) results.over6kTris.push(`${m.Name} (${tris})`);
          if (tris > 10000) results.over10kTris.push(`${m.Name} (${tris})`);
          if (meshes > 60) results.over60Meshes.push(`${m.Name} (${meshes})`);
          perMonster.push({ name: m.Name, size: m.size, meshes, tris });

          if (meshes === 0 || tmpSize.length() < 0.05) {
            results.invisible.push(m.Name);
          }
          const allGray = colors.size <= 1 && (colors.has('808080') || colors.has('ffffff') || colors.size === 0);
          if (allGray) results.grayOnly.push(m.Name);

          const rig = obj.userData && obj.userData.rig;
          if (!rig || !rig.body) results.noRig.push(m.Name);

          const sig = `${meshes}|${tris}|${verts}|${tmpSize.x.toFixed(2)}x${tmpSize.y.toFixed(2)}x${tmpSize.z.toFixed(2)}|${[...colors].sort().join(',')}|${[...texKinds].sort().join(',')}`;
          if (results.signatures.has(sig)) {
            results.duplicateSignatures.push(`${m.Name} == ${results.signatures.get(sig)}`);
          } else {
            results.signatures.set(sig, m.Name);
          }
          results.modeled++;
        } catch (err) {
          results.broken.push(`${m.Name} (${err.message})`);
        }
      });

      results.medianMeshes = median(results.meshCounts);
      results.medianTriangles = median(results.triCounts);
      results.topTriangles = perMonster.slice().sort((a, b) => b.tris - a.tris).slice(0, 12);
      results.topMeshes = perMonster.slice().sort((a, b) => b.meshes - a.meshes).slice(0, 12);
      results.sharedTextures = kit.getTextureStats ? kit.getTextureStats() : null;
      results.environments = auditEnvironments();

      const envSummary = Object.entries(results.environments)
        .map(([id, v]) => `${id}: ${v.drawCalls} calls (${v.triangles.toLocaleString()} tris)`)
        .join(' | ');
      const over10List = results.over10kTris.length ? ` [${results.over10kTris.join(', ')}]` : '';
      const over60List = results.over60Meshes.length ? ` [${results.over60Meshes.join(', ')}]` : '';

      const bar = document.getElementById('galAuditBar');
      bar.classList.add('visible');
      bar.innerHTML =
        `<strong>407-Model Live Audit:</strong> ${results.modeled}/${results.total} modeled &middot; ` +
        `Tris Median/Max: <strong>${results.medianTriangles.toLocaleString()} / ${results.maxTriangles.toLocaleString()}</strong> (${results.maxTrianglesName}) &middot; ` +
        `Meshes Median/Max: <strong>${results.medianMeshes} / ${results.maxMeshes}</strong> (${results.maxMeshesName}) &middot; ` +
        `&gt;4k: <strong>${results.over4kTris.length}</strong> &middot; ` +
        `&gt;6k: <strong>${results.over6kTris.length}</strong> &middot; ` +
        `&gt;10k: <strong>${results.over10kTris.length}</strong>${over10List} &middot; ` +
        `&gt;60 meshes: <strong>${results.over60Meshes.length}</strong>${over60List} &middot; ` +
        `Textured: <strong>${results.texturedModels}/${results.total}</strong> (${results.sharedTextures ? results.sharedTextures.totalTextures : 0} shared GPU textures) &middot; ` +
        `Broken: <strong>${results.broken.length}</strong> &middot; Invisible: <strong>${results.invisible.length}</strong> &middot; Gray: <strong>${results.grayOnly.length}</strong> &middot; NoRig: <strong>${results.noRig.length}</strong> &middot; Duplicates: <strong>${results.duplicateSignatures.length}</strong>` +
        `<div style="margin-top:5px;opacity:0.88;font-size:11px">Env Draw Calls: ${envSummary}</div>`;

      global.__LAST_MODEL_AUDIT__ = results;
      return results;
    }

    /* ---- Deterministic Animation Phase Capture Helper (Rest / Mid-Idle / Mid-Attack / Death) ---- */
    function renderPhaseMatrix(monsterName, attackAnim = 'bite') {
      ensureInspectorStage();
      const m = db.find(x => x.Name === monsterName);
      if (!m) return null;
      openInspector(m);
      manualStepMode = true;

      const actor = inspAnim.actors.get('insp');
      if (!actor) return null;
      const dist = Math.max(3.2, (actor.rig.height || 2.0) * 2.05);
      const targetY = (actor.rig.height || 2.0) * 0.5;
      inspRenderer.setSize(480, 360, false);
      inspCam.aspect = 480 / 360;
      inspCam.updateProjectionMatrix();
      inspCam.position.set(Math.sin(0.32) * dist, targetY + dist * 0.24, Math.cos(0.32) * dist);
      inspCam.lookAt(0, targetY, 0);

      const snapshotState = () => {
        const r = actor.rig;
        const jw = new THREE.Vector3();
        if (r.jaw) r.jaw.getWorldPosition(jw);
        return {
          headRot: r.head ? [r.head.rotation.x, r.head.rotation.y, r.head.rotation.z] : null,
          jawRot: r.jaw ? [r.jaw.rotation.x, r.jaw.rotation.y, r.jaw.rotation.z] : null,
          bodyPos: [r.body.position.x, r.body.position.y, r.body.position.z],
          rootRotX: actor.root.rotation.x
        };
      };

      const phases = {};
      // 1. Rest pose (t = 0 before animation overrides)
      inspRenderer.render(inspScene, inspCam);
      phases.rest = { state: snapshotState(), dataUrl: stageCanvas.toDataURL('image/png') };

      // 2. Mid-idle (t = 1.75s — peak head sway + idle jaw opening)
      actor.phase = 0;
      inspAnim.update(0.016, 1.75, inspCam);
      inspRenderer.render(inspScene, inspCam);
      phases.idle = { state: snapshotState(), dataUrl: stageCanvas.toDataURL('image/png') };

      // 3. Mid-attack (peak frame u ~ 0.48)
      const atk = (m.actions && m.actions[0]) || { anim: attackAnim, dmg: 'physical', name: attackAnim };
      inspAnim.triggerAttack('insp', atk.anim || attackAnim, atk.dmg || 'physical', atk.name || attackAnim);
      actor.action.t = actor.action.dur * 0.46;
      inspAnim.update(0.016, 2.2, inspCam);
      inspRenderer.render(inspScene, inspCam);
      phases.attack = { actionName: atk.name, actionType: atk.anim, state: snapshotState(), dataUrl: stageCanvas.toDataURL('image/png') };

      // 4. Mid-death collapse & ember glow
      inspAnim.triggerDeath('insp');
      actor.deathProgress = 0.72;
      inspAnim.update(0.016, 2.8, inspCam);
      inspRenderer.render(inspScene, inspCam);
      phases.death = { state: snapshotState(), dataUrl: stageCanvas.toDataURL('image/png') };

      // Restore live loop cleanly
      inspAnim.reviveActor('insp');
      manualStepMode = false;
      return phases;
    }

    document.getElementById('btnRunAudit').addEventListener('click', runFullModelAudit);
    global.__GALLERY_APP__ = { runFullModelAudit, renderGrid, openInspector, renderPhaseMatrix, auditEnvironments };

    renderGrid();
  }

  global.GalleryApp = { initGalleryView };
})(window);
