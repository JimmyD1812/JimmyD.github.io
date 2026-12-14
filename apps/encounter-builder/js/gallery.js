/* ============================================================================
   MODEL GALLERY CONTROLLER (?view=gallery)
   Renders all 407 procedural 3D monster models using a single shared offscreen
   WebGL thumbnail renderer (fast & zero context exhaustion), plus a full live
   interactive animation stage inspector and an automated 407-model audit tool.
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

    // Single Shared Offscreen WebGL Renderer for fast card thumbnail snapshots
    const thumbW = 240, thumbH = 180;
    const thumbRenderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, preserveDrawingBuffer: true });
    thumbRenderer.setSize(thumbW, thumbH);
    const thumbScene = new THREE.Scene();
    const thumbCam = new THREE.PerspectiveCamera(40, thumbW / thumbH, 0.1, 80);
    const tHemi = new THREE.HemisphereLight(0xfff4e0, 0x26283a, 1.05);
    const tKey = new THREE.DirectionalLight(0xffeed4, 1.35);
    tKey.position.set(5, 9, 8);
    const tRim = new THREE.DirectionalLight(0x78a8ff, 0.75);
    tRim.position.set(-6, 5, -7);
    thumbScene.add(tHemi, tKey, tRim);

    const thumbCache = new Map(); // name -> dataURL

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

      const maxDim = Math.max(size.x, size.y, size.z, 0.5);
      const dist = maxDim * 1.95;
      thumbCam.position.set(center.x + dist * 0.25, center.y + maxDim * 0.26, center.z + dist);
      thumbCam.lookAt(center);

      thumbRenderer.render(thumbScene, thumbCam);
      ctx.clearRect(0, 0, thumbW, thumbH);
      ctx.drawImage(thumbRenderer.domElement, 0, 0);
      try {
        thumbCache.set(monsterName, thumbRenderer.domElement.toDataURL('image/png'));
      } catch (_) {}
      thumbScene.remove(obj);
    }

    // Lazy Thumbnail Observer (only renders visible cards)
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
      const q = searchInput.value.toLowerCase().trim();
      const t = typeSel.value;
      const cr = crSel.value;
      const sz = sizeSel.value;

      const filtered = db.filter(m => {
        if (q && !m.Name.toLowerCase().includes(q)) return false;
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

    function ensureInspectorStage() {
      if (inspRenderer) return;
      inspRenderer = new THREE.WebGLRenderer({ canvas: stageCanvas, antialias: true });
      inspRenderer.shadowMap.enabled = true;
      inspScene = new THREE.Scene();
      inspCam = new THREE.PerspectiveCamera(42, 1.3, 0.1, 100);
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
        inspOrbitDist = Math.max(2.0, Math.min(16, inspOrbitDist + e.deltaY * 0.004));
      }, { passive: false });

      const clock = new THREE.Clock();
      function loop() {
        requestAnimationFrame(loop);
        if (!modal.classList.contains('open')) return;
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
        const targetY = actor ? (actor.rig.height || 2.0) * 0.5 : 1.0;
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
      inspOrbitDist = Math.max(3.2, (actor.rig.height || 2.0) * 2.15);
      inspOrbitYaw = 0.35;
      inspOrbitPitch = 0.24;

      document.getElementById('galInspName').textContent = monster.Name;
      document.getElementById('galInspTags').textContent = `${monster.size} ${monster.type} | CR ${monster['CR Level']} | AC ${monster.AC} | HP ${monster.HP}`;

      // Show articulated named parts summary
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
      let meshCount = 0;
      root.traverse(o => { if (o.isMesh) meshCount++; });
      document.getElementById('galPartsBox').textContent = `Meshes: ${meshCount} | Height: ${(r.height || 0).toFixed(2)}u\nParts: ${partNames.join(', ')}`;

      // Stat-block Attack Preview Buttons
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

      // Generic Reactions (Entrance, Roar, Flinch, Die, Revive)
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

      // Condition Visual Preview Toggles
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

    document.getElementById('galCloseModal').addEventListener('click', () => modal.classList.remove('open'));
    modal.addEventListener('click', (e) => { if (e.target === modal) modal.classList.remove('open'); });

    /* ---- Automated 407-Model Audit Runner ---- */
    function runFullModelAudit() {
      const results = {
        total: db.length,
        modeled: 0,
        broken: [],
        invisible: [],
        grayOnly: [],
        noRig: [],
        duplicateSignatures: [],
        signatures: new Map()
      };

      const tmpBox = new THREE.Box3();
      const tmpSize = new THREE.Vector3();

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
          let verts = 0;
          const colors = new Set();
          const geoTypes = {};
          obj.traverse(o => {
            if (o.isMesh) {
              meshes++;
              if (o.geometry && o.geometry.attributes && o.geometry.attributes.position) {
                verts += o.geometry.attributes.position.count;
              }
              const gt = (o.geometry && o.geometry.type) || 'G';
              geoTypes[gt] = (geoTypes[gt] || 0) + 1;
              if (o.material && o.material.color) {
                colors.add(o.material.color.getHexString());
              }
            }
          });

          if (meshes === 0 || tmpSize.length() < 0.05) {
            results.invisible.push(m.Name);
          }
          // Check untextured-gray (single flat gray #808080/#ffffff only)
          const allGray = colors.size <= 1 && (colors.has('808080') || colors.has('ffffff') || colors.size === 0);
          if (allGray) results.grayOnly.push(m.Name);

          const rig = obj.userData && obj.userData.rig;
          if (!rig || !rig.body) results.noRig.push(m.Name);

          // Structural + visual signature (mesh count + geometry breakdown + proportions + colors)
          const sig = `${meshes}|${verts}|${tmpSize.x.toFixed(2)}x${tmpSize.y.toFixed(2)}x${tmpSize.z.toFixed(2)}|${Object.entries(geoTypes).sort().join(',')}|${[...colors].sort().join(',')}`;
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

      const bar = document.getElementById('galAuditBar');
      bar.classList.add('visible');
      bar.innerHTML =
        `<strong>407-Model Live Three.js Audit:</strong> ${results.modeled}/${results.total} instantiated cleanly &middot; ` +
        `Broken: <strong>${results.broken.length}</strong> &middot; ` +
        `Invisible: <strong>${results.invisible.length}</strong> &middot; ` +
        `Untextured-Gray: <strong>${results.grayOnly.length}</strong> &middot; ` +
        `Missing Rig: <strong>${results.noRig.length}</strong> &middot; ` +
        `Duplicate Signatures: <strong>${results.duplicateSignatures.length}</strong>` +
        (results.duplicateSignatures.length ? `<div style="margin-top:6px;color:#ffcc88">Duplicates: ${results.duplicateSignatures.slice(0, 12).join('; ')}</div>` : '');

      global.__LAST_MODEL_AUDIT__ = results;
      return results;
    }

    document.getElementById('btnRunAudit').addEventListener('click', runFullModelAudit);
    global.__GALLERY_APP__ = { runFullModelAudit, renderGrid, openInspector };

    renderGrid();
  }

  global.GalleryApp = { initGalleryView };
})(window);
