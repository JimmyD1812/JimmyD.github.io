/* ============================================================================
   Articulated Animation, Condition Visuals, PNG Standee & Combat VFX Engine
   Drives every 3D monster model and custom PNG standee token with idle,
   entrance, stat-block attacks, damage flinch, 5e conditions, and death.
   ============================================================================ */
(function (global) {
  'use strict';

  const DMG_COLORS = {
    physical:  0xe8d8be,
    fire:      0xff5518,
    cold:      0x58dcff,
    lightning: 0x4ea4ff,
    acid:      0x74e824,
    poison:    0x48c440,
    necrotic:  0x8b35d6,
    radiant:   0xffe472,
    psychic:   0xe848c4,
    force:     0x6c72ff,
    thunder:   0xa8d0ff
  };

  function createAnimEngine(THREE, scene, onCameraEffect) {
    const actors = new Map(); // id -> ActorState
    const vfxList = [];       // temporary animated VFX objects
    const vfxGroup = new THREE.Group();
    vfxGroup.name = 'combat_vfx_group';
    scene.add(vfxGroup);

    const sharedRingGeo = new THREE.TorusGeometry(1, 0.06, 6, 24);
    const sharedConeGeo = new THREE.ConeGeometry(1.1, 3.6, 14, 1, true);
    const sharedSlashGeo = new THREE.TorusGeometry(1.15, 0.14, 6, 18, Math.PI * 0.82);
    const sharedParticleGeo = new THREE.OctahedronGeometry(0.11, 0);
    const sharedStarGeo = new THREE.OctahedronGeometry(0.14, 0);

    function dmgHex(dmgType) {
      return DMG_COLORS[dmgType] || DMG_COLORS.physical;
    }

    function wallNow() {
      return (typeof performance !== 'undefined' && performance.now ? performance.now() : Date.now()) * 0.001;
    }

    /* ---- Build a 3D PNG Standee Token for Custom / Override Monsters ---- */
    function buildPngToken(dataUrl, sizeCategory, pngMeta) {
      const targetH = (global.ThreeKit && global.ThreeKit.SIZE_TARGET_HEIGHT[sizeCategory]) || 1.92;
      const meta = pngMeta || { scale: 1, yOffset: 0, flipX: false };
      const root = new THREE.Group();
      root.name = 'png_token_root';
      const body = new THREE.Group();
      body.name = 'body';
      root.add(body);

      const baseR = Math.max(0.42, targetH * 0.34);
      // Ornate beveled tabletop token base
      const baseMat = new THREE.MeshStandardMaterial({ color: 0x1c1714, roughness: 0.5, metalness: 0.45 });
      const rimMat = new THREE.MeshStandardMaterial({ color: 0xb89348, roughness: 0.35, metalness: 0.78 });
      const baseDisk = new THREE.Mesh(new THREE.CylinderGeometry(baseR * 0.92, baseR, 0.12, 24), baseMat);
      baseDisk.position.y = 0.06;
      baseDisk.castShadow = true;
      baseDisk.receiveShadow = true;
      body.add(baseDisk);

      const rim = new THREE.Mesh(new THREE.TorusGeometry(baseR * 0.95, 0.032, 6, 28), rimMat);
      rim.rotation.x = Math.PI / 2;
      rim.position.y = 0.11;
      body.add(rim);

      // Standee upright transparent plane (billboarded to camera Y axis each frame)
      const cardHolder = new THREE.Group();
      cardHolder.name = 'billboard_card';
      body.add(cardHolder);

      const cardH = targetH * (meta.scale || 1);
      const planeMat = new THREE.MeshBasicMaterial({
        color: 0xffffff,
        transparent: true,
        alphaTest: 0.04,
        side: THREE.DoubleSide
      });
      planeMat.userData.origColor = new THREE.Color(0xffffff);
      planeMat.userData.origOpacity = 1;
      planeMat.userData.origTransparent = true;

      const planeGeo = new THREE.PlaneGeometry(cardH, cardH);
      const plane = new THREE.Mesh(planeGeo, planeMat);
      plane.position.y = 0.12 + cardH * 0.5 + (meta.yOffset || 0);
      plane.scale.x = meta.flipX ? -1 : 1;
      plane.castShadow = true;
      cardHolder.add(plane);

      // Load PNG preserving alpha transparency and aspect ratio
      if (dataUrl) {
        const img = new Image();
        img.onload = () => {
          const aspect = img.width && img.height ? img.width / img.height : 1;
          const tex = new THREE.Texture(img);
          tex.needsUpdate = true;
          if (THREE.SRGBColorSpace) tex.colorSpace = THREE.SRGBColorSpace;
          planeMat.map = tex;
          planeMat.needsUpdate = true;
          plane.scale.x = (meta.flipX ? -1 : 1) * aspect;
        };
        img.src = dataUrl;
      }

      const rig = {
        root,
        body,
        cardHolder,
        plane,
        isPngToken: true,
        floating: false,
        flyHeight: 0,
        sizeCategory: sizeCategory || 'Medium',
        baseBodyPos: new THREE.Vector3(0, 0, 0),
        height: cardH + 0.14 + Math.max(0, meta.yOffset || 0),
        radius: baseR
      };
      root.userData.rig = rig;
      return root;
    }

    /* ---- Ground Contact Shadow under every Monster ---- */
    function attachGroundShadow(root, radius) {
      const shGeo = new THREE.CircleGeometry(Math.max(0.5, radius * 1.18), 24);
      const shMat = new THREE.MeshBasicMaterial({
        color: 0x050304,
        transparent: true,
        opacity: 0.48,
        depthWrite: false
      });
      const sh = new THREE.Mesh(shGeo, shMat);
      sh.rotation.x = -Math.PI / 2;
      sh.position.y = 0.015;
      sh.name = 'ground_shadow';
      root.add(sh);
      return sh;
    }

    /* ---- Register / Unregister Monster Actor ---- */
    function registerActor(id, root, slotPos, opts = {}) {
      const rig = root.userData.rig;
      attachGroundShadow(root, rig.radius || 0.75);

      const condGroup = new THREE.Group();
      condGroup.name = 'condition_vfx';
      root.add(condGroup);

      // Collect all mesh materials for flinch/condition/dissolve tinting
      const materials = [];
      root.traverse((obj) => {
        if (obj.isMesh && obj.name !== 'ground_shadow' && obj.material) {
          const mats = Array.isArray(obj.material) ? obj.material : [obj.material];
          mats.forEach(m => {
            if (!m.userData.origColor && m.color) m.userData.origColor = m.color.clone();
            if (!m.userData.origEmissive && m.emissive) m.userData.origEmissive = m.emissive.clone();
            if (m.userData.origEmissiveIntensity === undefined) m.userData.origEmissiveIntensity = m.emissiveIntensity || 0;
            if (m.userData.origOpacity === undefined) m.userData.origOpacity = m.opacity !== undefined ? m.opacity : 1;
            if (m.userData.origTransparent === undefined) m.userData.origTransparent = !!m.transparent;
            materials.push(m);
          });
        }
      });

      const actor = {
        id,
        root,
        rig,
        materials,
        condGroup,
        targetPos: slotPos.clone(),
        baseRotY: opts.rotY || 0,
        phase: Math.random() * Math.PI * 2,
        conditions: [],
        isDead: false,
        deathProgress: 0,
        deathStartWall: 0,
        flinchTimer: 0,
        flinchStartWall: 0,
        entrance: opts.skipEntrance ? null : {
          style: opts.entrance || 'stalk',
          t: 0,
          dur: opts.bossMode ? 1.65 : 1.15,
          startWall: wallNow()
        },
        action: null,
        fleeing: false
      };

      root.position.copy(slotPos);
      root.rotation.y = actor.baseRotY;
      if (actor.entrance) {
        initEntrancePose(actor);
      }

      actors.set(id, actor);
      return actor;
    }

    function unregisterActor(id) {
      const actor = actors.get(id);
      if (actor) {
        scene.remove(actor.root);
        actors.delete(id);
      }
    }

    function initEntrancePose(actor) {
      const style = actor.entrance.style;
      const p = actor.targetPos;
      const h = actor.rig.height || 2.0;
      if (style === 'stalk') {
        actor.root.position.set(p.x, p.y, p.z - 6.5);
      } else if (style === 'emerge') {
        actor.root.position.set(p.x, p.y - h - 0.6, p.z);
        spawnShockwave(p, 0x8a7254, actor.rig.radius * 1.4, 1.0);
      } else if (style === 'drop' || style === 'fly_in') {
        actor.root.position.set(p.x, p.y + (style === 'fly_in' ? 6.5 : 8.5), p.z - (style === 'fly_in' ? 4.0 : 0));
      } else if (style === 'burst') {
        actor.root.position.copy(p);
        actor.root.scale.setScalar(0.05);
        spawnBurst(new THREE.Vector3(p.x, p.y + h * 0.45, p.z), 0xff8833, 18, 1.3);
      } else if (style === 'materialize') {
        actor.root.position.copy(p);
        spawnShockwave(p, 0x9b66ff, actor.rig.radius * 1.6, 1.15);
      }
    }

    /* ---- Trigger Combat Animations ---- */
    function triggerAttack(id, animType, dmgType, label) {
      const actor = actors.get(id);
      if (!actor || actor.isDead) return;
      const type = animType || 'claw';
      const color = dmgHex(dmgType);

      if (type === 'flee') {
        actor.fleeing = true;
        actor.action = { type: 'flee', dmgColor: color, t: 0, dur: 1.25, startWall: wallNow(), vfxSpawned: false };
        return;
      }

      const durMap = {
        breath: 1.45, spell: 1.25, wail: 1.2, roar: 1.25,
        ray: 1.05, gaze: 1.05, stomp: 1.05, wing: 1.1,
        bite: 0.85, claw: 0.82, slash: 0.85, thrust: 0.8,
        slam: 0.95, tail: 0.92, tentacle: 0.95, gore: 0.9,
        ranged: 0.9, web: 1.0, spores: 1.1, engulf: 1.05, constrict: 1.0
      };
      actor.action = {
        type,
        dmgColor: color,
        label: label || type,
        t: 0,
        dur: durMap[type] || 0.9,
        startWall: wallNow(),
        vfxSpawned: false
      };
    }

    function triggerDamage(id) {
      const actor = actors.get(id);
      if (!actor) return;
      actor.flinchTimer = 0.48;
      actor.flinchStartWall = wallNow();
      const p = actor.root.position.clone();
      p.y += (actor.rig.height || 1.8) * 0.55;
      spawnBurst(p, 0xff2222, 12, 0.9);
      if (onCameraEffect) onCameraEffect('hit');
    }

    function triggerDeath(id) {
      const actor = actors.get(id);
      if (!actor || actor.isDead) return;
      actor.isDead = true;
      actor.deathProgress = 0.001;
      actor.deathStartWall = wallNow();
      const p = actor.root.position.clone();
      p.y += (actor.rig.height || 1.8) * 0.4;
      spawnBurst(p, 0xff5a1f, 26, 1.4);
      if (onCameraEffect) onCameraEffect('shake', 0.45);
    }

    function reviveActor(id) {
      const actor = actors.get(id);
      if (!actor) return;
      actor.isDead = false;
      actor.deathProgress = 0;
      actor.fleeing = false;
      actor.root.visible = true;
      actor.root.rotation.set(0, actor.baseRotY, 0);
      actor.root.position.copy(actor.targetPos);
      actor.root.scale.setScalar(1);
      restoreMaterials(actor);
    }

    function setConditions(id, conditions) {
      const actor = actors.get(id);
      if (!actor) return;
      actor.conditions = Array.isArray(conditions) ? conditions.slice() : [];
      rebuildConditionVisuals(actor);
    }

    function rebuildConditionVisuals(actor) {
      while (actor.condGroup.children.length > 0) {
        actor.condGroup.remove(actor.condGroup.children[0]);
      }
      const h = actor.rig.height || 1.9;
      const r = Math.max(0.55, actor.rig.radius || 0.65);
      const conds = new Set(actor.conditions);

      if (conds.has('Stunned') || conds.has('Paralyzed') || conds.has('Incapacitated')) {
        const ring = new THREE.Group();
        ring.name = 'cond_stun_ring';
        ring.position.y = h + 0.32;
        const m = new THREE.MeshBasicMaterial({ color: conds.has('Paralyzed') ? 0x68d8ff : 0xffdf55 });
        for (let i = 0; i < 4; i++) {
          const ang = (i / 4) * Math.PI * 2;
          const st = new THREE.Mesh(sharedStarGeo, m);
          st.position.set(Math.cos(ang) * r * 0.68, 0, Math.sin(ang) * r * 0.68);
          ring.add(st);
        }
        actor.condGroup.add(ring);
      }

      if (conds.has('Poisoned')) {
        const pg = new THREE.Group();
        pg.name = 'cond_poison';
        const pm = new THREE.MeshBasicMaterial({ color: 0x52e038, transparent: true, opacity: 0.72 });
        for (let i = 0; i < 6; i++) {
          const b = new THREE.Mesh(sharedParticleGeo, pm);
          b.position.set((Math.random() - 0.5) * r * 1.2, Math.random() * h, (Math.random() - 0.5) * r * 1.2);
          b.userData.speed = 0.6 + Math.random() * 0.7;
          pg.add(b);
        }
        actor.condGroup.add(pg);
      }

      if (conds.has('Restrained') || conds.has('Grappled')) {
        const cm = new THREE.MeshBasicMaterial({ color: 0xd69e38, transparent: true, opacity: 0.8 });
        for (let i = 0; i < 2; i++) {
          const band = new THREE.Mesh(sharedRingGeo, cm);
          band.scale.setScalar(r * 0.85);
          band.position.y = h * (0.35 + i * 0.28);
          band.rotation.set(Math.PI / 2 + (i === 0 ? 0.25 : -0.25), 0, 0);
          actor.condGroup.add(band);
        }
      }

      if (conds.has('Charmed')) {
        const cg = new THREE.Group();
        cg.name = 'cond_charmed';
        cg.position.y = h + 0.22;
        const cm = new THREE.MeshBasicMaterial({ color: 0xff66b8 });
        for (let i = 0; i < 3; i++) {
          const d = new THREE.Mesh(sharedStarGeo, cm);
          d.position.set(Math.cos(i * 2.1) * r * 0.55, i * 0.14, Math.sin(i * 2.1) * r * 0.55);
          cg.add(d);
        }
        actor.condGroup.add(cg);
      }

      if (conds.has('Frightened')) {
        const fm = new THREE.MeshBasicMaterial({ color: 0x9b45ff, transparent: true, opacity: 0.65 });
        const aura = new THREE.Mesh(sharedRingGeo, fm);
        aura.name = 'cond_fright';
        aura.scale.setScalar(r * 1.15);
        aura.rotation.x = Math.PI / 2;
        aura.position.y = 0.08;
        actor.condGroup.add(aura);
      }

      if (conds.has('Blinded')) {
        const bm = new THREE.MeshBasicMaterial({ color: 0x1a1424, transparent: true, opacity: 0.85 });
        const band = new THREE.Mesh(sharedRingGeo, bm);
        band.scale.setScalar(r * 0.52);
        band.rotation.x = Math.PI / 2;
        band.position.y = h * 0.84;
        actor.condGroup.add(band);
      }
    }

    function restoreMaterials(actor) {
      actor.materials.forEach(m => {
        if (m.color && m.userData.origColor) m.color.copy(m.userData.origColor);
        if (m.emissive && m.userData.origEmissive) m.emissive.copy(m.userData.origEmissive);
        if (m.emissiveIntensity !== undefined) m.emissiveIntensity = m.userData.origEmissiveIntensity;
        m.opacity = m.userData.origOpacity;
        m.transparent = m.userData.origTransparent;
      });
    }

    /* ---- Procedural Combat VFX Spawners ---- */
    function spawnSlashArc(pos, rotY, color, scale = 1) {
      const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.92, side: THREE.DoubleSide });
      const mesh = new THREE.Mesh(sharedSlashGeo, m);
      mesh.position.copy(pos);
      mesh.rotation.set(0.35, rotY, -0.65);
      mesh.scale.setScalar(scale);
      vfxGroup.add(mesh);
      vfxList.push({ mesh, t: 0, dur: 0.38, kind: 'slash', initScale: scale });
    }

    function spawnBreathCone(origin, forwardDir, color, length = 4.6) {
      const g = new THREE.Group();
      g.position.copy(origin);
      const outerMat = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.42, side: THREE.DoubleSide, depthWrite: false });
      const innerMat = new THREE.MeshBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.65, side: THREE.DoubleSide, depthWrite: false });
      const c1 = new THREE.Mesh(sharedConeGeo, outerMat);
      c1.rotation.x = -Math.PI / 2;
      c1.position.z = length * 0.5;
      c1.scale.set(length * 0.34, length / 3.6, length * 0.34);
      const c2 = new THREE.Mesh(sharedConeGeo, innerMat);
      c2.rotation.x = -Math.PI / 2;
      c2.position.z = length * 0.42;
      c2.scale.set(length * 0.16, (length * 0.85) / 3.6, length * 0.16);
      g.add(c1, c2);
      g.lookAt(origin.clone().add(forwardDir));
      vfxGroup.add(g);
      vfxList.push({ mesh: g, mats: [outerMat, innerMat], t: 0, dur: 0.92, kind: 'breath' });
      spawnBurst(origin.clone().add(forwardDir.clone().multiplyScalar(length * 0.55)), color, 20, 1.5);
    }

    function spawnRay(origin, forwardDir, color, length = 7.5) {
      const g = new THREE.Group();
      g.position.copy(origin);
      const beamMat = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.92 });
      const coreMat = new THREE.MeshBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.95 });
      const b1 = new THREE.Mesh(new THREE.CylinderGeometry(0.11, 0.11, length, 8), beamMat);
      b1.rotation.x = Math.PI / 2;
      b1.position.z = length * 0.5;
      const b2 = new THREE.Mesh(new THREE.CylinderGeometry(0.045, 0.045, length, 6), coreMat);
      b2.rotation.x = Math.PI / 2;
      b2.position.z = length * 0.5;
      g.add(b1, b2);
      g.lookAt(origin.clone().add(forwardDir));
      vfxGroup.add(g);
      vfxList.push({ mesh: g, mats: [beamMat, coreMat], t: 0, dur: 0.52, kind: 'ray' });
    }

    function spawnProjectile(origin, forwardDir, color) {
      const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.95 });
      const orb = new THREE.Mesh(new THREE.OctahedronGeometry(0.24, 1), m);
      orb.position.copy(origin);
      vfxGroup.add(orb);
      vfxList.push({ mesh: orb, mat: m, vel: forwardDir.clone().multiplyScalar(14), t: 0, dur: 0.55, kind: 'projectile' });
    }

    function spawnShockwave(pos, color, maxRadius = 3.2, dur = 0.65) {
      const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.85, side: THREE.DoubleSide });
      const ring = new THREE.Mesh(sharedRingGeo, m);
      ring.position.set(pos.x, Math.max(0.08, pos.y + 0.08), pos.z);
      ring.rotation.x = Math.PI / 2;
      ring.scale.setScalar(0.2);
      vfxGroup.add(ring);
      vfxList.push({ mesh: ring, mat: m, t: 0, dur, maxRadius, kind: 'shockwave' });
    }

    function spawnSpellCircle(pos, color, radius = 1.6) {
      const g = new THREE.Group();
      g.position.set(pos.x, pos.y + 0.1, pos.z);
      const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.85 });
      const r1 = new THREE.Mesh(sharedRingGeo, m);
      r1.rotation.x = Math.PI / 2;
      r1.scale.setScalar(radius);
      const r2 = new THREE.Mesh(sharedRingGeo, m);
      r2.rotation.x = Math.PI / 2;
      r2.scale.setScalar(radius * 0.66);
      g.add(r1, r2);
      vfxGroup.add(g);
      vfxList.push({ mesh: g, mat: m, t: 0, dur: 1.05, kind: 'spellCircle' });
    }

    function spawnBurst(origin, color, count = 14, spread = 1.0) {
      for (let i = 0; i < count; i++) {
        const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.95 });
        const p = new THREE.Mesh(sharedParticleGeo, m);
        p.position.copy(origin);
        const vel = new THREE.Vector3(
          (Math.random() - 0.5) * 4.5 * spread,
          (0.8 + Math.random() * 2.8) * spread,
          (Math.random() - 0.5) * 4.5 * spread
        );
        vfxGroup.add(p);
        vfxList.push({ mesh: p, mat: m, vel, t: 0, dur: 0.55 + Math.random() * 0.45, kind: 'particle' });
      }
    }

    /* ---- Main Frame Update Loop ---- */
    function update(dt, elapsed, camera) {
      // Wall-clock timing so entrances, attacks, death, flinch, and VFX stay real-time even at low FPS or after backgrounded tabs (even if caller clamps dt)
      const nowSec = wallNow();
      const realDt = Math.max(0, dt || 0);
      const safeDt = Math.min(realDt, 0.05);

      actors.forEach(actor => {
        const rig = actor.rig;
        const t = elapsed + actor.phase;
        const conds = new Set(actor.conditions);
        const frozen = conds.has('Petrified') || conds.has('Paralyzed');

        // 1. Billboard PNG standee card toward camera on Y axis
        if (rig.isPngToken && rig.cardHolder && camera) {
          const dx = camera.position.x - actor.root.position.x;
          const dz = camera.position.z - actor.root.position.z;
          rig.cardHolder.rotation.y = Math.atan2(dx, dz) - actor.root.rotation.y;
        }

        // 2. Entrance Animation (wall-clock real-time)
        if (actor.entrance) {
          actor.entrance.t = Math.max(actor.entrance.t + realDt, nowSec - actor.entrance.startWall);
          const u = Math.min(1, actor.entrance.t / actor.entrance.dur);
          const ease = 1 - Math.pow(1 - u, 3);
          const p = actor.targetPos;
          const h = rig.height || 2.0;

          if (actor.entrance.style === 'stalk') {
            actor.root.position.set(p.x, p.y + Math.abs(Math.sin(u * Math.PI * 6)) * 0.12 * (1 - u), p.z - 6.5 * (1 - ease));
          } else if (actor.entrance.style === 'emerge') {
            actor.root.position.set(p.x, p.y - (h + 0.6) * (1 - ease), p.z);
          } else if (actor.entrance.style === 'drop' || actor.entrance.style === 'fly_in') {
            const startY = actor.entrance.style === 'fly_in' ? 6.5 : 8.5;
            const startZ = actor.entrance.style === 'fly_in' ? -4.0 : 0;
            actor.root.position.set(p.x, p.y + startY * (1 - ease), p.z + startZ * (1 - ease));
            if (u >= 1) {
              spawnShockwave(p, 0xd8c8a8, Math.max(1.2, rig.radius * 1.8), 0.55);
              if (onCameraEffect) onCameraEffect('shake', 0.35);
            }
          } else if (actor.entrance.style === 'burst') {
            const sc = 0.05 + 0.95 * ease + Math.sin(u * Math.PI) * 0.15;
            actor.root.scale.setScalar(sc);
          } else if (actor.entrance.style === 'materialize') {
            actor.materials.forEach(m => {
              m.transparent = true;
              m.opacity = m.userData.origOpacity * ease;
            });
          }

          if (u >= 1) {
            actor.root.position.copy(p);
            actor.root.scale.setScalar(1);
            actor.entrance = null;
          }
        }

        // 3. Death Collapse & Ember Dissolve (wall-clock real-time)
        if (actor.isDead) {
          actor.deathProgress = Math.min(1.6, Math.max(actor.deathProgress + realDt * 0.72, (nowSec - actor.deathStartWall) * 0.72));
          const d = actor.deathProgress;
          const fall = Math.min(1, d * 1.5);
          actor.root.rotation.x = -Math.PI * 0.48 * fall;
          actor.root.position.y = actor.targetPos.y - Math.max(0, d - 0.55) * (rig.height || 1.8) * 0.75;
          const fade = Math.max(0, 1 - Math.max(0, d - 0.5) * 1.15);
          actor.materials.forEach(m => {
            m.transparent = true;
            m.opacity = m.userData.origOpacity * fade;
            if (m.emissive) {
              m.emissive.setHex(0xff4410);
              m.emissiveIntensity = Math.min(1.8, d * 2.2) * fade;
            }
          });
          if (d >= 1.55) actor.root.visible = false;
          return;
        }

        // 4. Reset body base pose before layering idle + attack + conditions
        rig.body.position.copy(rig.baseBodyPos);
        rig.body.rotation.set(0, 0, 0);
        if (!actor.entrance) {
          actor.root.position.x = actor.targetPos.x;
          actor.root.position.z = actor.targetPos.z;
          actor.root.position.y = actor.targetPos.y;
        }

        // 5. Continuous Idle Animation (breathing, wings, tail, tentacles, eyestalks, extra heads)
        if (!frozen) {
          const breathe = Math.sin(t * 2.1);
          rig.body.position.y += (rig.floating ? Math.sin(t * 1.8) * 0.16 : breathe * 0.032);
          rig.body.rotation.z = Math.sin(t * 1.1) * (rig.isPngToken ? 0.032 : 0.018);

          if (rig.head) {
            rig.head.rotation.y = Math.sin(t * 0.9) * 0.14;
            rig.head.rotation.x = Math.sin(t * 1.4) * 0.05;
          }
          if (rig.jaw) {
            rig.jaw.rotation.x = 0.06 + Math.max(0, Math.sin(t * 1.7)) * 0.12;
          }
          if (rig.leftWing && rig.rightWing) {
            const flap = Math.sin(t * (rig.floating ? 4.2 : 2.2)) * (rig.floating ? 0.36 : 0.16);
            rig.leftWing.rotation.z = 0.12 + flap;
            rig.rightWing.rotation.z = -0.12 - flap;
          }
          if (rig.tail) {
            rig.tail.rotation.y = Math.sin(t * 2.0) * 0.24;
            if (rig.tail.userData.joints) {
              rig.tail.userData.joints.forEach((j, idx) => {
                if (idx > 0) j.rotation.y = Math.sin(t * 2.3 - idx * 0.55) * 0.16;
              });
            }
          }
          if (rig.leftArm) rig.leftArm.rotation.x = -0.25 + Math.sin(t * 1.8) * 0.08;
          if (rig.rightArm) rig.rightArm.rotation.x = -0.40 - Math.sin(t * 1.8) * 0.08;
          if (rig.extraArms) {
            rig.extraArms.forEach((ea, i) => {
              ea.rotation.x = -0.45 + Math.sin(t * 2.2 + i) * 0.12;
            });
          }
          if (rig.tentacles) {
            rig.tentacles.forEach((tent, i) => {
              tent.rotation.y = Math.sin(t * 2.6 + i * 1.1) * 0.28;
              tent.rotation.x = Math.cos(t * 2.1 + i * 0.9) * 0.22;
            });
          }
          if (rig.eyestalks) {
            rig.eyestalks.forEach((es, i) => {
              es.rotation.z = Math.sin(t * 2.0 + i * 0.8) * 0.24;
              es.rotation.x = Math.cos(t * 1.7 + i * 1.3) * 0.22;
            });
          }
          if (rig.extraHeads) {
            rig.extraHeads.forEach((eh, i) => {
              eh.rotation.y = Math.sin(t * 1.3 + i * 1.4) * 0.22;
              eh.rotation.x = Math.cos(t * 1.6 + i) * 0.10;
            });
          }
        }

        // 6. Active Attack / Action Animation (wall-clock real-time)
        if (actor.action) {
          actor.action.t = Math.max(actor.action.t + realDt, nowSec - actor.action.startWall);
          const u = Math.min(1, actor.action.t / actor.action.dur);
          const act = actor.action;
          const h = rig.height || 1.9;
          const forward = new THREE.Vector3(0, 0, 1).applyAxisAngle(new THREE.Vector3(0, 1, 0), actor.baseRotY);
          const mouthPos = actor.root.position.clone().add(new THREE.Vector3(0, h * 0.72, 0)).add(forward.clone().multiplyScalar(rig.radius * 0.8));

          if (act.type === 'bite' || act.type === 'gore' || act.type === 'engulf') {
            const lunge = Math.sin(u * Math.PI);
            rig.body.position.z += lunge * 0.85;
            rig.body.rotation.x = lunge * 0.28;
            if (rig.neck) rig.neck.rotation.x = lunge * 0.45;
            if (rig.jaw) rig.jaw.rotation.x = u < 0.55 ? lunge * 0.95 : (1 - u) * 0.15;
            if (!act.vfxSpawned && u > 0.42) {
              act.vfxSpawned = true;
              spawnBurst(mouthPos.clone().add(forward.clone().multiplyScalar(0.6)), act.dmgColor, 12, 0.9);
              if (onCameraEffect) onCameraEffect('shake', 0.28);
            }
          } else if (act.type === 'claw' || act.type === 'slash' || act.type === 'thrust') {
            const windup = u < 0.35 ? -u / 0.35 : Math.sin(((u - 0.35) / 0.65) * Math.PI);
            rig.body.position.z += Math.max(0, windup) * 0.72;
            rig.body.rotation.y = windup * (act.type === 'thrust' ? 0.15 : 0.42);
            if (rig.rightArm) rig.rightArm.rotation.x = -0.4 - windup * 1.45;
            if (rig.leftArm && act.type === 'claw') rig.leftArm.rotation.x = -0.25 - windup * 1.15;
            if (rig.extraArms) rig.extraArms.forEach((ea, i) => { ea.rotation.x = -0.4 - windup * (1.2 + (i % 2) * 0.4); });
            if (!act.vfxSpawned && u > 0.40) {
              act.vfxSpawned = true;
              const hitPos = actor.root.position.clone().add(new THREE.Vector3(0, h * 0.55, 0)).add(forward.clone().multiplyScalar(rig.radius + 0.7));
              spawnSlashArc(hitPos, actor.baseRotY, act.dmgColor, Math.max(0.85, rig.radius * 1.25));
              if (onCameraEffect) onCameraEffect('shake', 0.24);
            }
          } else if (act.type === 'slam' || act.type === 'stomp') {
            const rise = u < 0.45 ? u / 0.45 : Math.max(0, 1 - (u - 0.45) / 0.25);
            rig.body.position.y += rise * (act.type === 'stomp' ? 0.55 : 0.28);
            rig.body.rotation.x = -rise * 0.25 + (u > 0.45 ? 0.22 * Math.sin((u - 0.45) * Math.PI * 1.8) : 0);
            if (rig.leftArm) rig.leftArm.rotation.x = -2.2 * rise;
            if (rig.rightArm) rig.rightArm.rotation.x = -2.2 * rise;
            if (!act.vfxSpawned && u > 0.55) {
              act.vfxSpawned = true;
              const impact = actor.root.position.clone().add(forward.clone().multiplyScalar(rig.radius * 0.9));
              spawnShockwave(impact, act.dmgColor, Math.max(2.2, rig.radius * 2.6), 0.72);
              spawnBurst(impact.clone().add(new THREE.Vector3(0, 0.2, 0)), act.dmgColor, 16, 1.2);
              if (onCameraEffect) onCameraEffect('shake', 0.45);
            }
          } else if (act.type === 'tail') {
            const spin = Math.sin(u * Math.PI);
            rig.body.rotation.y = spin * Math.PI * 0.85;
            if (rig.tail) rig.tail.rotation.y = spin * 1.4;
            if (!act.vfxSpawned && u > 0.42) {
              act.vfxSpawned = true;
              spawnSlashArc(actor.root.position.clone().add(new THREE.Vector3(0, h * 0.35, 0)).add(forward.clone().multiplyScalar(rig.radius + 0.6)), actor.baseRotY, act.dmgColor, rig.radius * 1.5);
              if (onCameraEffect) onCameraEffect('shake', 0.3);
            }
          } else if (act.type === 'tentacle' || act.type === 'constrict') {
            const whip = Math.sin(u * Math.PI);
            rig.body.position.z += whip * 0.55;
            if (rig.tentacles) rig.tentacles.forEach((tn, i) => { tn.rotation.x = whip * 1.15; tn.rotation.y = (i % 2 === 0 ? 1 : -1) * whip * 0.6; });
            if (rig.rightArm) rig.rightArm.rotation.x = -0.3 - whip * 1.3;
            if (!act.vfxSpawned && u > 0.38) {
              act.vfxSpawned = true;
              spawnSlashArc(mouthPos.clone().add(forward.clone().multiplyScalar(0.8)), actor.baseRotY, act.dmgColor, rig.radius * 1.2);
              if (onCameraEffect) onCameraEffect('shake', 0.22);
            }
          } else if (act.type === 'breath') {
            const rear = u < 0.35 ? u / 0.35 : Math.max(0, 1 - (u - 0.35) / 0.2);
            const exhale = u >= 0.35 ? Math.sin(((u - 0.35) / 0.65) * Math.PI) : 0;
            rig.body.rotation.x = -rear * 0.32 + exhale * 0.20;
            if (rig.neck) rig.neck.rotation.x = -rear * 0.48 + exhale * 0.35;
            if (rig.jaw) rig.jaw.rotation.x = Math.max(rear * 0.4, exhale * 0.98);
            if (!act.vfxSpawned && u > 0.36) {
              act.vfxSpawned = true;
              spawnBreathCone(mouthPos, forward, act.dmgColor, Math.max(4.0, rig.height * 2.1));
              if (onCameraEffect) onCameraEffect('shake', 0.38);
            }
          } else if (act.type === 'spell' || act.type === 'spores' || act.type === 'web') {
            const lift = Math.sin(u * Math.PI);
            rig.body.position.y += lift * 0.25;
            if (rig.leftArm) rig.leftArm.rotation.x = -1.8 * lift;
            if (rig.rightArm) rig.rightArm.rotation.x = -1.8 * lift;
            if (!act.vfxSpawned && u > 0.25) {
              act.vfxSpawned = true;
              spawnSpellCircle(actor.root.position, act.dmgColor, Math.max(1.3, rig.radius * 1.7));
              spawnBurst(mouthPos.clone().add(forward.clone().multiplyScalar(0.5)), act.dmgColor, 20, 1.3);
            }
          } else if (act.type === 'ray' || act.type === 'gaze' || act.type === 'ranged') {
            const aim = Math.sin(u * Math.PI);
            rig.body.rotation.x = -aim * 0.12;
            if (rig.rightArm) rig.rightArm.rotation.x = -1.2 * aim;
            if (!act.vfxSpawned && u > 0.32) {
              act.vfxSpawned = true;
              if (act.type === 'ranged') spawnProjectile(mouthPos, forward, act.dmgColor);
              else spawnRay(mouthPos, forward, act.dmgColor, 8.0);
            }
          } else if (act.type === 'wail' || act.type === 'roar') {
            const swell = Math.sin(u * Math.PI);
            rig.body.rotation.x = -swell * 0.28;
            rig.body.position.y += swell * 0.18;
            if (rig.jaw) rig.jaw.rotation.x = swell * 0.95;
            if (rig.leftWing && rig.rightWing) {
              rig.leftWing.rotation.z = 0.55 * swell;
              rig.rightWing.rotation.z = -0.55 * swell;
            }
            if (!act.vfxSpawned && u > 0.28) {
              act.vfxSpawned = true;
              spawnShockwave(actor.root.position.clone().add(new THREE.Vector3(0, h * 0.65, 0)), act.dmgColor, Math.max(3.6, rig.height * 1.9), 0.85);
              if (onCameraEffect) onCameraEffect('shake', 0.35);
            }
          } else if (act.type === 'wing') {
            const sweep = Math.sin(u * Math.PI);
            rig.body.position.y += sweep * 0.45;
            if (rig.leftWing && rig.rightWing) {
              rig.leftWing.rotation.y = 0.85 * sweep;
              rig.rightWing.rotation.y = -0.85 * sweep;
            }
            if (!act.vfxSpawned && u > 0.42) {
              act.vfxSpawned = true;
              spawnShockwave(actor.root.position.clone().add(forward.clone().multiplyScalar(1.2)), act.dmgColor, Math.max(3.2, rig.radius * 2.8), 0.7);
              if (onCameraEffect) onCameraEffect('shake', 0.32);
            }
          } else if (act.type === 'flee') {
            actor.root.rotation.y = actor.baseRotY + Math.min(1, u * 3) * Math.PI;
            actor.root.position.z = actor.targetPos.z - u * 9.5;
          }

          if (u >= 1) {
            actor.action = null;
          }
        }

        // 7. Condition Posture & Material Overrides
        if (conds.has('Prone') || conds.has('Unconscious')) {
          rig.body.rotation.z = Math.PI * 0.48;
          rig.body.position.y = Math.min(rig.body.position.y, 0.35);
        }
        if (conds.has('Frightened')) {
          rig.body.position.x += Math.sin(elapsed * 42) * 0.04;
        }
        if (conds.has('Exhaustion')) {
          rig.body.rotation.x += 0.22;
        }

        // Condition orbiting VFX animation
        actor.condGroup.children.forEach(c => {
          if (c.name === 'cond_stun_ring' || c.name === 'cond_charmed') {
            c.rotation.y += safeDt * 2.8;
          } else if (c.name === 'cond_poison') {
            c.children.forEach(b => {
              b.position.y += safeDt * (b.userData.speed || 0.8);
              if (b.position.y > (rig.height || 2)) b.position.y = 0.1;
            });
          } else if (c.name === 'cond_fright') {
            const pulse = 1 + Math.sin(elapsed * 8) * 0.08;
            c.scale.setScalar(Math.max(0.55, rig.radius || 0.65) * 1.15 * pulse);
          }
        });

        // 8. Damage Flinch & Condition Material Tints (wall-clock real-time)
        if (actor.flinchTimer > 0) {
          actor.flinchTimer = Math.max(0, Math.min(actor.flinchTimer - realDt, 0.48 - (nowSec - actor.flinchStartWall)));
          const f = actor.flinchTimer / 0.48;
          rig.body.position.z -= Math.sin(f * Math.PI) * 0.35;
          rig.body.rotation.x -= Math.sin(f * Math.PI) * 0.22;
          actor.materials.forEach(m => {
            if (m.emissive) {
              m.emissive.setHex(0xff1a1a);
              m.emissiveIntensity = 1.45 * f;
            } else if (m.color && m.userData.origColor) {
              m.color.setHex(0xff5555);
            }
          });
        } else if (!actor.entrance) {
          actor.materials.forEach(m => {
            if (conds.has('Petrified')) {
              if (m.color) m.color.setHex(0x8a8c8e);
              if (m.emissive) m.emissiveIntensity = 0;
            } else if (conds.has('Poisoned')) {
              if (m.color && m.userData.origColor) m.color.copy(m.userData.origColor).lerp(new THREE.Color(0x55d838), 0.38);
              if (m.emissive) { m.emissive.setHex(0x28aa20); m.emissiveIntensity = 0.35 + Math.sin(elapsed * 5) * 0.15; }
            } else {
              if (m.color && m.userData.origColor) m.color.copy(m.userData.origColor);
              if (m.emissive && m.userData.origEmissive) {
                m.emissive.copy(m.userData.origEmissive);
                m.emissiveIntensity = m.userData.origEmissiveIntensity;
              }
            }
            if (conds.has('Invisible')) {
              m.transparent = true;
              m.opacity = 0.22;
            } else {
              m.opacity = m.userData.origOpacity;
              m.transparent = m.userData.origTransparent;
            }
          });
        }

        // 8b. Opt-in per-model live animation hook (e.g. elemental flame flicker, tornado spin, wave ripple)
        if (typeof rig.onUpdate === 'function' && !frozen && actor.flinchTimer <= 0 && !conds.has('Petrified')) {
          rig.onUpdate(t, realDt, actor);
        }
      });

      // 9. Update temporary VFX (wall-clock real-time)
      for (let i = vfxList.length - 1; i >= 0; i--) {
        const v = vfxList[i];
        if (v.startWall === undefined) v.startWall = nowSec;
        v.t = Math.max(v.t + realDt, nowSec - v.startWall);
        const u = Math.min(1, v.t / v.dur);
        if (v.kind === 'slash') {
          v.mesh.rotation.z += safeDt * 11;
          v.mesh.scale.setScalar(v.initScale * (1 + u * 0.45));
          v.mesh.material.opacity = (1 - u) * 0.92;
        } else if (v.kind === 'breath') {
          const grow = Math.min(1, u * 3.2);
          v.mesh.scale.setScalar(0.3 + grow * 0.85);
          v.mats.forEach(m => { m.opacity = (1 - u) * 0.58; });
        } else if (v.kind === 'ray') {
          v.mats.forEach(m => { m.opacity = (1 - u); });
        } else if (v.kind === 'projectile') {
          v.mesh.position.addScaledVector(v.vel, safeDt);
          v.mesh.rotation.y += safeDt * 10;
          v.mat.opacity = 1 - u * 0.7;
        } else if (v.kind === 'shockwave') {
          v.mesh.scale.setScalar(0.2 + u * v.maxRadius);
          v.mat.opacity = (1 - u) * 0.85;
        } else if (v.kind === 'spellCircle') {
          v.mesh.rotation.y += safeDt * 2.5;
          v.mat.opacity = Math.sin(u * Math.PI) * 0.85;
        } else if (v.kind === 'particle') {
          v.mesh.position.addScaledVector(v.vel, safeDt);
          v.vel.y -= safeDt * 2.5;
          v.mesh.rotation.x += safeDt * 5;
          v.mat.opacity = 1 - u;
        }

        if (u >= 1) {
          vfxGroup.remove(v.mesh);
          vfxList.splice(i, 1);
        }
      }
    }

    return {
      actors,
      buildPngToken,
      registerActor,
      unregisterActor,
      triggerAttack,
      triggerDamage,
      triggerDeath,
      reviveActor,
      setConditions,
      spawnShockwave,
      spawnBurst,
      update
    };
  }

  global.AnimEngine = { createAnimEngine, DMG_COLORS };
})(window);
