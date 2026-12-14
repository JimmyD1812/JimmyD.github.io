/* ============================================================================
   Procedural Three.js Anatomical Kit (K)
   Pure procedural Three.js geometry only — zero external model files, zero
   image textures standing in for models. Every monster built via K receives
   named articulated parts for idle, entrance, stat-block attacks, damage
   flinch, condition visuals, and death dissolve animations.
   ============================================================================ */
(function (global) {
  'use strict';

  const SIZE_TARGET_HEIGHT = {
    Tiny: 0.72,
    Small: 1.22,
    Medium: 1.92,
    Large: 2.95,
    Huge: 4.15,
    Gargantuan: 5.45
  };

  function createKit(THREE) {
    const geoCache = new Map();

    function cachedGeo(key, factory) {
      let g = geoCache.get(key);
      if (!g) {
        g = factory();
        geoCache.set(key, g);
      }
      return g;
    }

    const G = {
      sphere: (r = 0.5, ws = 12, hs = 10) => cachedGeo(`sp_${r}_${ws}_${hs}`, () => new THREE.SphereGeometry(r, ws, hs)),
      box: (w = 1, h = 1, d = 1) => cachedGeo(`bx_${w}_${h}_${d}`, () => new THREE.BoxGeometry(w, h, d)),
      cyl: (rt = 0.5, rb = 0.5, h = 1, s = 10) => cachedGeo(`cy_${rt}_${rb}_${h}_${s}`, () => new THREE.CylinderGeometry(rt, rb, h, s)),
      cone: (r = 0.5, h = 1, s = 10) => cachedGeo(`cn_${r}_${h}_${s}`, () => new THREE.ConeGeometry(r, h, s)),
      ico: (r = 0.5, d = 0) => cachedGeo(`ic_${r}_${d}`, () => new THREE.IcosahedronGeometry(r, d)),
      dod: (r = 0.5, d = 0) => cachedGeo(`dd_${r}_${d}`, () => new THREE.DodecahedronGeometry(r, d)),
      oct: (r = 0.5, d = 0) => cachedGeo(`oc_${r}_${d}`, () => new THREE.OctahedronGeometry(r, d)),
      tet: (r = 0.5, d = 0) => cachedGeo(`tt_${r}_${d}`, () => new THREE.TetrahedronGeometry(r, d)),
      torus: (r = 0.5, t = 0.12, rs = 8, ts = 16) => cachedGeo(`tr_${r}_${t}_${rs}_${ts}`, () => new THREE.TorusGeometry(r, t, rs, ts)),
      ring: (ri = 0.3, ro = 0.5, s = 16) => cachedGeo(`rg_${ri}_${ro}_${s}`, () => new THREE.RingGeometry(ri, ro, s))
    };

    function mat(color, opts = {}) {
      const m = new THREE.MeshStandardMaterial({
        color: color,
        roughness: opts.rough !== undefined ? opts.rough : 0.68,
        metalness: opts.metal !== undefined ? opts.metal : 0.08,
        emissive: opts.emissive !== undefined ? new THREE.Color(opts.emissive) : new THREE.Color(0x000000),
        emissiveIntensity: opts.emissiveIntensity !== undefined ? opts.emissiveIntensity : (opts.emissive ? 0.55 : 0),
        transparent: !!opts.transparent || (opts.opacity !== undefined && opts.opacity < 1),
        opacity: opts.opacity !== undefined ? opts.opacity : 1,
        flatShading: opts.flat !== undefined ? opts.flat : true,
        side: opts.doubleSided ? THREE.DoubleSide : THREE.FrontSide
      });
      m.userData.origColor = m.color.clone();
      m.userData.origEmissive = m.emissive.clone();
      m.userData.origEmissiveIntensity = m.emissiveIntensity;
      m.userData.origOpacity = m.opacity;
      m.userData.origTransparent = m.transparent;
      return m;
    }

    function grp(name = '') {
      const g = new THREE.Group();
      if (name) g.name = name;
      return g;
    }

    function add(parent, geo, material, pos, rot, scl, name) {
      const mesh = new THREE.Mesh(geo, material);
      if (pos) mesh.position.set(pos[0], pos[1], pos[2]);
      if (rot) mesh.rotation.set(rot[0], rot[1], rot[2]);
      if (scl) mesh.scale.set(scl[0], scl[1], scl[2]);
      if (name) mesh.name = name;
      mesh.castShadow = true;
      mesh.receiveShadow = true;
      parent.add(mesh);
      return mesh;
    }

    function createRig(name) {
      const root = grp(name || 'monster_root');
      const body = grp('body');
      root.add(body);
      return {
        root,
        body,
        head: null,
        jaw: null,
        neck: null,
        leftArm: null,
        rightArm: null,
        extraArms: [],
        leftLeg: null,
        rightLeg: null,
        extraLegs: [],
        leftWing: null,
        rightWing: null,
        tail: null,
        tentacles: [],
        eyestalks: [],
        extraHeads: [],
        weapons: [],
        floating: false,
        flyHeight: 0,
        sizeCategory: 'Medium'
      };
    }

    /* ---- Sculpted Limb ---- */
    function makeLimb(len, rTop, rBot, skinMat, opts = {}) {
      const pivot = grp(opts.name || 'limb');
      const half = len * 0.5;
      add(pivot, G.cyl(rTop, (rTop + rBot) * 0.52, half, 8), skinMat, [0, -half * 0.5, 0]);
      if (opts.jointMat) {
        add(pivot, G.sphere((rTop + rBot) * 0.56, 8, 6), opts.jointMat, [0, -half, 0]);
      }
      const lowerMat = opts.lowerMat || skinMat;
      add(pivot, G.cyl((rTop + rBot) * 0.48, rBot, half, 8), lowerMat, [0, -half * 1.48, opts.bendZ || 0], [opts.bendAngle || 0, 0, 0]);
      const footY = -len;
      const footZ = (opts.bendZ || 0) * 1.6;
      const endMat = opts.clawMat || lowerMat;
      if (opts.end === 'claw') {
        add(pivot, G.sphere(rBot * 1.25, 7, 6), lowerMat, [0, footY, footZ]);
        for (let i = -1; i <= 1; i++) {
          add(pivot, G.cone(rBot * 0.35, rBot * 2.2, 5), endMat, [i * rBot * 0.65, footY - rBot * 0.6, footZ + rBot * 0.9], [1.1, 0, i * 0.15]);
        }
      } else if (opts.end === 'hoof') {
        add(pivot, G.cyl(rBot * 1.05, rBot * 1.35, rBot * 1.3, 7), endMat, [0, footY - rBot * 0.3, footZ + rBot * 0.15]);
      } else if (opts.end === 'paw') {
        add(pivot, G.sphere(rBot * 1.4, 8, 6), lowerMat, [0, footY, footZ + rBot * 0.5], null, [1.1, 0.55, 1.45]);
        for (let i = -1; i <= 1; i++) {
          add(pivot, G.cone(rBot * 0.25, rBot * 1.1, 5), endMat, [i * rBot * 0.55, footY - rBot * 0.1, footZ + rBot * 1.7], [1.45, 0, 0]);
        }
      } else if (opts.end === 'pincer') {
        add(pivot, G.cone(rBot * 1.1, rBot * 3.4, 6), endMat, [-rBot * 0.7, footY - rBot * 1.1, footZ + rBot * 0.7], [0.85, 0, -0.38]);
        add(pivot, G.cone(rBot * 1.1, rBot * 3.4, 6), endMat, [rBot * 0.7, footY - rBot * 1.1, footZ + rBot * 0.7], [0.85, 0, 0.38]);
      } else if (opts.end === 'hook') {
        add(pivot, G.cyl(rBot * 0.7, rBot * 0.55, rBot * 3.2, 7), endMat, [0, footY - rBot * 1.2, footZ + rBot * 0.8], [0.6, 0, 0]);
        add(pivot, G.cone(rBot * 0.55, rBot * 2.4, 6), endMat, [0, footY - rBot * 2.5, footZ + rBot * 1.8], [1.7, 0, 0]);
      } else if (opts.end === 'boot' || opts.end === 'foot') {
        add(pivot, G.box(rBot * 2.1, rBot * 1.1, rBot * 3.0), endMat, [0, footY - rBot * 0.3, footZ + rBot * 0.5]);
      } else if (opts.end === 'hand') {
        add(pivot, G.sphere(rBot * 1.15, 7, 6), lowerMat, [0, footY, footZ]);
      }
      if (opts.pauldronMat) {
        add(pivot, G.sphere(rTop * 1.65, 8, 6), opts.pauldronMat, [0, 0.02, 0], null, [1.1, 0.75, 1.05]);
      }
      if (opts.spikes) {
        for (let i = 0; i < opts.spikes; i++) {
          const frac = (i + 1) / (opts.spikes + 1);
          add(pivot, G.cone(rTop * 0.35, rTop * 1.4, 5), endMat, [0, -len * frac, -rTop * 0.8], [-1.3, 0, 0]);
        }
      }
      return pivot;
    }

    /* ---- Articulated Multi-Segment Chain (Tails, Tentacles, Necks, Serpents, Eyestalks) ---- */
    function makeChain(segs, rStart, rEnd, segLen, bodyMat, opts = {}) {
      const root = grp(opts.name || 'chain');
      const joints = [];
      let cur = root;
      const dir = opts.dir || [0, 0, -1]; // default extends backward (-Z)
      const curveX = opts.curveX || 0;
      const curveY = opts.curveY || 0;
      const spineMat = opts.spineMat || bodyMat;

      for (let i = 0; i < segs; i++) {
        const t0 = i / segs;
        const t1 = (i + 1) / segs;
        const r0 = rStart + (rEnd - rStart) * t0;
        const r1 = rStart + (rEnd - rStart) * t1;
        const joint = grp(`seg_${i}`);
        if (i > 0) {
          joint.position.set(dir[0] * segLen, dir[1] * segLen, dir[2] * segLen);
          joint.rotation.set(curveX, curveY, 0);
        }
        cur.add(joint);
        joints.push(joint);

        // Segment mesh oriented along dir
        const segMesh = new THREE.Mesh(G.cyl(r1, r0, segLen * 1.08, opts.radialSegs || 8), bodyMat);
        segMesh.castShadow = true;
        segMesh.receiveShadow = true;
        const vDir = new THREE.Vector3(dir[0], dir[1], dir[2]).normalize();
        const quat = new THREE.Quaternion().setFromUnitVectors(new THREE.Vector3(0, 1, 0), vDir);
        segMesh.quaternion.copy(quat);
        segMesh.position.copy(vDir.clone().multiplyScalar(segLen * 0.5));
        joint.add(segMesh);

        if (opts.spines && i < segs - 1) {
          add(joint, G.cone(r0 * 0.42, r0 * 1.9, 5), spineMat, [0, r0 * 1.1, dir[2] * segLen * 0.4], [-0.35, 0, 0]);
        }
        if (opts.rings) {
          add(joint, G.torus(r0 * 1.04, r0 * 0.16, 6, 12), spineMat, [dir[0] * segLen * 0.5, dir[1] * segLen * 0.5, dir[2] * segLen * 0.5]);
        }
        cur = joint;
      }

      // Tip decoration
      const tipPos = [dir[0] * segLen, dir[1] * segLen, dir[2] * segLen];
      const tipMat = opts.tipMat || spineMat;
      if (opts.tip === 'stinger') {
        add(cur, G.cone(rEnd * 1.6, segLen * 1.45, 6), tipMat, tipPos, [dir[2] < 0 ? -1.4 : 1.4, 0, 0]);
      } else if (opts.tip === 'club') {
        add(cur, G.dod(rStart * 0.95, 0), tipMat, tipPos);
        for (let k = 0; k < 5; k++) {
          const ang = (k / 5) * Math.PI * 2;
          add(cur, G.cone(rStart * 0.25, rStart * 0.95, 5), tipMat,
            [tipPos[0] + Math.cos(ang) * rStart * 0.9, tipPos[1] + Math.sin(ang) * rStart * 0.9, tipPos[2]],
            [0, 0, ang - Math.PI / 2]);
        }
      } else if (opts.tip === 'pad') {
        // Displacer beast spiked tentacle pad
        add(cur, G.box(rStart * 1.6, rStart * 0.45, segLen * 1.3), tipMat, tipPos);
        for (let k = -1; k <= 1; k++) {
          add(cur, G.cone(rStart * 0.22, rStart * 0.9, 5), opts.clawMat || tipMat, [tipPos[0] + k * rStart * 0.45, tipPos[1] - rStart * 0.4, tipPos[2]], [Math.PI, 0, 0]);
        }
      } else if (opts.tip === 'eye') {
        add(cur, G.sphere(rStart * 1.45, 10, 8), opts.eyeWhiteMat || mat(0xf4efe2, { rough: 0.3 }), tipPos);
        add(cur, G.sphere(rStart * 0.85, 8, 6), tipMat, [tipPos[0], tipPos[1], tipPos[2] + rStart * 0.95]);
      } else if (opts.tip === 'fin') {
        add(cur, G.cone(rStart * 1.35, segLen * 2.0, 4), tipMat, tipPos, [Math.PI * 0.5, 0, 0], [0.25, 1, 1]);
      } else if (opts.tip === 'spade') {
        add(cur, G.oct(rStart * 1.15, 0), tipMat, tipPos, [0, 0, 0], [1.2, 0.35, 1.6]);
      } else if (opts.tip === 'spikes') {
        for (let k = -1; k <= 1; k++) {
          add(cur, G.cone(rStart * 0.3, segLen * 1.35, 5), tipMat, [tipPos[0] + k * rStart * 0.65, tipPos[1], tipPos[2]], [-1.2, k * 0.35, 0]);
        }
      } else if (opts.tip === 'flame') {
        add(cur, G.cone(rStart * 1.3, segLen * 1.8, 6), tipMat, tipPos, [-1.1, 0, 0]);
      }

      root.userData.joints = joints;
      return root;
    }

    /* ---- Sculpted Wings ---- */
    function makeWing(style, span, chord, boneMat, memMat, side) {
      // side: -1 = left, +1 = right
      const pivot = grp(side < 0 ? 'leftWing' : 'rightWing');
      const s = side;

      if (style === 'bat' || style === 'dragon') {
        // Upper arm bone
        add(pivot, G.cyl(0.065 * span, 0.085 * span, span * 0.45, 6), boneMat, [s * span * 0.21, span * 0.18, -0.05], [0, 0, -s * 0.95]);
        // Wrist spur claw
        add(pivot, G.cone(0.055 * span, 0.22 * span, 5), boneMat, [s * span * 0.42, span * 0.38, 0.06], [0.5, 0, -s * 0.35]);
        // Outer leading edge spar
        add(pivot, G.cyl(0.04 * span, 0.065 * span, span * 0.62, 6), boneMat, [s * span * 0.69, span * 0.26, -0.14], [0.15, 0, -s * 1.78]);
        // 4 radiating wing fingers + membrane panels
        const fingers = [
          { dx: 0.96, dy: 0.14, dz: -0.22 },
          { dx: 0.85, dy: -0.22, dz: -0.26 },
          { dx: 0.62, dy: -0.40, dz: -0.20 },
          { dx: 0.34, dy: -0.44, dz: -0.12 }
        ];
        const wristX = s * span * 0.41;
        const wristY = span * 0.33;
        fingers.forEach((f, idx) => {
          const ex = s * span * f.dx;
          const ey = span * f.dy;
          const len = Math.hypot(ex - wristX, ey - wristY);
          const ang = Math.atan2(ey - wristY, ex - wristX);
          add(pivot, G.cyl(0.018 * span, 0.032 * span, len, 5), boneMat,
            [(wristX + ex) * 0.5, (wristY + ey) * 0.5, f.dz * 0.6], [0, 0, ang - Math.PI / 2]);
          // Membrane plate between fingers
          const wPanel = len * 0.92;
          const hPanel = chord * (0.48 - idx * 0.06);
          add(pivot, G.box(wPanel, hPanel, 0.025 * span), memMat,
            [(wristX + ex) * 0.52, (wristY + ey) * 0.5 - hPanel * 0.22, f.dz * 0.72],
            [0.12, -s * 0.14, ang]);
        });
      } else if (style === 'feathered') {
        // Layered sculpted feathers in a majestic fan arc
        const count = 8;
        add(pivot, G.box(span * 0.52, chord * 0.22, 0.08 * span), boneMat, [s * span * 0.26, span * 0.16, -0.05], [0, 0, s * 0.4]);
        for (let i = 0; i < count; i++) {
          const frac = i / (count - 1);
          const fx = s * span * (0.14 + frac * 0.82);
          const fy = span * (0.12 + Math.sin(frac * Math.PI * 0.72) * 0.28) - frac * chord * 0.18;
          const fLen = chord * (0.58 + Math.sin(frac * Math.PI) * 0.58);
          add(pivot, G.box(span * 0.14, fLen, 0.035 * span), i % 2 === 0 ? memMat : boneMat,
            [fx, fy - fLen * 0.35, -0.08 - frac * 0.12],
            [0.08, -s * 0.12, s * (-0.38 - frac * 0.72)]);
        }
      } else if (style === 'insect') {
        // Dual translucent upper + lower veined wings
        add(pivot, G.sphere(0.5, 10, 6), memMat, [s * span * 0.48, span * 0.22, -0.06], [0.15, -s * 0.2, s * 0.35], [span * 0.95, chord * 0.48, 0.04]);
        add(pivot, G.sphere(0.5, 10, 6), memMat, [s * span * 0.36, -span * 0.12, -0.08], [0.15, -s * 0.2, -s * 0.32], [span * 0.72, chord * 0.36, 0.04]);
        add(pivot, G.cyl(0.015 * span, 0.025 * span, span * 0.85, 5), boneMat, [s * span * 0.42, span * 0.26, -0.04], [0, 0, -s * 1.28]);
      } else if (style === 'skeletal') {
        // Bone spars with sparse tattered strips
        add(pivot, G.cyl(0.055 * span, 0.075 * span, span * 0.48, 6), boneMat, [s * span * 0.22, span * 0.2, -0.05], [0, 0, -s * 0.95]);
        add(pivot, G.cyl(0.035 * span, 0.055 * span, span * 0.6, 6), boneMat, [s * span * 0.66, span * 0.28, -0.14], [0.1, 0, -s * 1.75]);
        for (let i = 0; i < 4; i++) {
          const ang = -0.35 - i * 0.32;
          const len = span * (0.72 - i * 0.1);
          add(pivot, G.cyl(0.015 * span, 0.025 * span, len, 5), boneMat,
            [s * span * (0.42 + (0.28 - i * 0.05)), span * (0.14 - i * 0.12), -0.14], [0, 0, s * ang]);
          if (i < 3) {
            add(pivot, G.box(len * 0.45, chord * 0.22, 0.02), memMat,
              [s * span * (0.45 + i * 0.1), span * (0.04 - i * 0.09), -0.16], [0, 0, s * ang]);
          }
        }
      } else {
        // Flame / shadow / radiant energy plumes
        for (let i = 0; i < 6; i++) {
          const frac = i / 5;
          add(pivot, G.cone(chord * (0.18 + frac * 0.1), span * (0.55 + frac * 0.45), 6), i % 2 === 0 ? memMat : boneMat,
            [s * span * (0.25 + frac * 0.48), span * (0.15 + frac * 0.22) - i * 0.06, -0.08],
            [0, 0, -s * (0.7 + frac * 0.7)]);
        }
      }
      return pivot;
    }

    /* ---- Sculpted Beast/Dragon Head with Articulated Jaw & Crown/Horns ---- */
    function makeJawedHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const accent = opts.accentMat || skin;
      const eyeM = opts.eyeMat || mat(0xffaa22, { emissive: 0xff8800, emissiveIntensity: 0.9, rough: 0.2 });
      const toothM = opts.toothMat || mat(0xf2ebd8, { rough: 0.35 });
      const snoutLen = (opts.snoutLen || 0.75) * s;

      // Cranium
      add(head, G.box(0.56 * s, 0.46 * s, 0.62 * s), skin, [0, 0.08 * s, 0]);
      // Upper snout
      add(head, G.box(0.38 * s, 0.24 * s, snoutLen), skin, [0, 0.05 * s, 0.28 * s + snoutLen * 0.45]);
      // Nostrils / nose ridge
      add(head, G.box(0.22 * s, 0.10 * s, snoutLen * 0.75), accent, [0, 0.18 * s, 0.25 * s + snoutLen * 0.42]);
      // Brow ridges + Eyes
      for (const sx of [-1, 1]) {
        add(head, G.box(0.14 * s, 0.08 * s, 0.26 * s), accent, [sx * 0.24 * s, 0.22 * s, 0.20 * s], [0, sx * 0.2, sx * -0.15]);
        add(head, G.sphere(0.08 * s, 8, 6), eyeM, [sx * 0.24 * s, 0.14 * s, 0.26 * s]);
      }
      // Upper teeth
      const tCount = opts.teeth !== undefined ? opts.teeth : 4;
      for (let i = 0; i < tCount; i++) {
        const z = 0.34 * s + (i / Math.max(1, tCount - 1)) * snoutLen * 0.78;
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.035 * s, 0.12 * s, 4), toothM, [sx * 0.15 * s, -0.09 * s, z], [Math.PI, 0, 0]);
        }
      }

      // Articulated Lower Jaw
      const jaw = grp('jaw');
      jaw.position.set(0, -0.10 * s, 0.08 * s);
      add(jaw, G.box(0.34 * s, 0.14 * s, snoutLen * 0.92), skin, [0, -0.04 * s, snoutLen * 0.45]);
      for (let i = 0; i < Math.max(2, tCount - 1); i++) {
        const z = 0.18 * s + (i / Math.max(1, tCount - 1)) * snoutLen * 0.72;
        for (const sx of [-1, 1]) {
          add(jaw, G.cone(0.03 * s, 0.10 * s, 4), toothM, [sx * 0.13 * s, 0.07 * s, z]);
        }
      }
      if (opts.chinSpikes) {
        add(jaw, G.cone(0.06 * s, 0.24 * s, 5), accent, [0, -0.16 * s, snoutLen * 0.55], [Math.PI + 0.3, 0, 0]);
      }
      if (opts.tongueMat) {
        add(jaw, G.box(0.14 * s, 0.04 * s, snoutLen * 0.85), opts.tongueMat, [0, 0.05 * s, snoutLen * 0.55]);
      }
      head.add(jaw);

      // Horn / Crest / Frill Architecture
      const hMat = opts.hornMat || accent;
      const hs = opts.hornStyle || 'none';
      const hl = (opts.hornLen || 0.7) * s;
      if (hs === 'swept') {
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.09 * s, hl, 6), hMat, [sx * 0.22 * s, 0.34 * s, -0.22 * s], [-1.05, sx * 0.22, -sx * 0.28]);
          if (opts.doubleHorns) {
            add(head, G.cone(0.06 * s, hl * 0.65, 5), hMat, [sx * 0.30 * s, 0.16 * s, -0.24 * s], [-1.25, sx * 0.38, -sx * 0.45]);
          }
        }
      } else if (hs === 'forward') {
        // Iconic Black Dragon forward-curving horns
        for (const sx of [-1, 1]) {
          add(head, G.cyl(0.05 * s, 0.09 * s, hl * 0.65, 6), hMat, [sx * 0.24 * s, 0.36 * s, -0.14 * s], [-0.45, 0, -sx * 0.45]);
          add(head, G.cone(0.055 * s, hl * 0.72, 6), hMat, [sx * 0.38 * s, 0.56 * s, 0.16 * s], [0.95, 0, -sx * 0.18]);
        }
      } else if (hs === 'nasal') {
        // Iconic Blue Dragon giant nose horn + wide frilled ears
        add(head, G.cone(0.12 * s, hl * 1.1, 6), hMat, [0, 0.34 * s, 0.26 * s + snoutLen * 0.6], [0.45, 0, 0]);
        for (const sx of [-1, 1]) {
          add(head, G.box(0.32 * s, 0.22 * s, 0.06 * s), hMat, [sx * 0.36 * s, 0.18 * s, -0.12 * s], [0, -sx * 0.45, sx * 0.2]);
        }
      } else if (hs === 'finCrest') {
        // Iconic Green Dragon tall curved fin crest
        for (let i = 0; i < 4; i++) {
          add(head, G.cone(0.07 * s, hl * (0.95 - i * 0.14), 5), hMat, [0, 0.34 * s + (0.12 - i * 0.04) * s, (0.14 - i * 0.16) * s], [-0.55 - i * 0.18, 0, 0], [0.35, 1, 1.3]);
        }
      } else if (hs === 'iceCrest') {
        // Iconic White Dragon jagged triple ice crown
        for (const sx of [-1, 0, 1]) {
          add(head, G.cone(0.09 * s, hl * (sx === 0 ? 1.05 : 0.8), 4), hMat, [sx * 0.20 * s, 0.38 * s, -0.18 * s], [-0.85, 0, -sx * 0.32]);
        }
      } else if (hs === 'whiskers') {
        // Iconic Gold Dragon flowing whiskers & twin swept horns
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.075 * s, hl * 1.05, 6), hMat, [sx * 0.20 * s, 0.35 * s, -0.26 * s], [-1.15, sx * 0.15, -sx * 0.2]);
          add(head, G.cyl(0.015 * s, 0.03 * s, hl * 1.15, 5), hMat, [sx * 0.32 * s, -0.02 * s, 0.22 * s + snoutLen * 0.5], [0.2, 0, sx * 1.15]);
        }
      } else if (hs === 'silverCrest') {
        // Iconic Silver Dragon tall noble fluted crest + chin beard-plates
        add(head, G.box(0.10 * s, hl * 0.88, 0.62 * s), hMat, [0, 0.44 * s, -0.08 * s], [-0.35, 0, 0]);
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.07 * s, hl * 0.78, 6), hMat, [sx * 0.24 * s, 0.30 * s, -0.26 * s], [-1.1, 0, -sx * 0.35]);
        }
      } else if (hs === 'brassPlates') {
        // Iconic Brass Dragon broad wing-like ear plates
        for (const sx of [-1, 1]) {
          add(head, G.box(hl * 0.92, 0.36 * s, 0.06 * s), hMat, [sx * (0.24 * s + hl * 0.38), 0.28 * s, -0.18 * s], [-0.3, -sx * 0.45, sx * 0.38]);
        }
      } else if (hs === 'bronzeFrill') {
        // Iconic Bronze Dragon swept fluted fin-frills
        for (const sx of [-1, 1]) {
          for (let i = 0; i < 3; i++) {
            add(head, G.cone(0.065 * s, hl * (0.95 - i * 0.15), 5), hMat, [sx * (0.28 + i * 0.05) * s, (0.34 - i * 0.12) * s, -0.22 * s], [-1.1, sx * 0.2, -sx * (0.4 + i * 0.18)]);
          }
        }
      } else if (hs === 'copperRidges') {
        // Iconic Copper Dragon segmented backward horns & cheek frills
        for (const sx of [-1, 1]) {
          add(head, G.cyl(0.04 * s, 0.08 * s, hl * 1.05, 6), hMat, [sx * 0.22 * s, 0.32 * s, -0.26 * s], [-1.2, sx * 0.18, -sx * 0.22]);
          add(head, G.box(0.18 * s, 0.16 * s, 0.32 * s), hMat, [sx * 0.32 * s, 0.02 * s, -0.05 * s], [0, sx * 0.3, 0]);
        }
      } else if (hs === 'bull') {
        for (const sx of [-1, 1]) {
          add(head, G.cyl(0.07 * s, 0.10 * s, hl * 0.65, 7), hMat, [sx * 0.38 * s, 0.26 * s, 0.02 * s], [0, 0, -sx * 1.35]);
          add(head, G.cone(0.075 * s, hl * 0.72, 7), hMat, [sx * (0.38 * s + hl * 0.35), 0.44 * s, 0.18 * s], [0.55, 0, -sx * 0.25]);
        }
      } else if (hs === 'ram') {
        for (const sx of [-1, 1]) {
          add(head, G.torus(0.24 * s, 0.075 * s, 6, 12), hMat, [sx * 0.32 * s, 0.18 * s, -0.05 * s], [0, Math.PI * 0.48, 0]);
        }
      } else if (hs === 'ears') {
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.11 * s, 0.34 * s, 5), accent, [sx * 0.22 * s, 0.38 * s, -0.05 * s], [0.15, 0, -sx * 0.28]);
        }
      } else if (hs === 'mane') {
        for (let k = 0; k < 10; k++) {
          const ang = (k / 10) * Math.PI * 2;
          add(head, G.cone(0.14 * s, 0.42 * s, 5), hMat, [Math.cos(ang) * 0.34 * s, 0.08 * s + Math.sin(ang) * 0.34 * s, -0.08 * s], [-0.4, 0, ang - Math.PI / 2]);
        }
      } else if (hs === 'antlers') {
        for (const sx of [-1, 1]) {
          add(head, G.cyl(0.03 * s, 0.05 * s, hl * 1.1, 5), hMat, [sx * 0.26 * s, 0.56 * s, -0.04 * s], [-0.2, 0, -sx * 0.48]);
          add(head, G.cone(0.03 * s, hl * 0.55, 5), hMat, [sx * 0.44 * s, 0.76 * s, 0.12 * s], [0.55, 0, -sx * 0.2]);
          add(head, G.cone(0.025 * s, hl * 0.48, 5), hMat, [sx * 0.18 * s, 0.80 * s, 0.06 * s], [0.35, 0, sx * 0.25]);
        }
      }

      return { head, jaw };
    }

    /* ---- Sculpted Beaked Head (Owlbear, Axe Beak, Griffon, Roc, Kenku, Aarakocra) ---- */
    function makeBeakedHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const beakMat = opts.beakMat || mat(0xd8a832, { rough: 0.4 });
      const eyeM = opts.eyeMat || mat(0xffcc22, { emissive: 0xffaa00, emissiveIntensity: 0.85 });

      add(head, G.sphere(0.38 * s, 10, 8), skin, [0, 0.06 * s, 0]);
      // Curved upper beak
      add(head, G.cone(0.17 * s, 0.56 * s * (opts.beakLen || 1), 6), beakMat, [0, 0.05 * s, 0.42 * s], [1.68, 0, 0], [0.8, 1, 1.15]);
      // Articulated lower beak jaw
      const jaw = grp('jaw');
      jaw.position.set(0, -0.06 * s, 0.22 * s);
      add(jaw, G.cone(0.12 * s, 0.38 * s * (opts.beakLen || 1), 5), beakMat, [0, -0.03 * s, 0.18 * s], [1.55, 0, 0]);
      head.add(jaw);

      for (const sx of [-1, 1]) {
        add(head, G.sphere(0.085 * s, 8, 6), eyeM, [sx * 0.21 * s, 0.14 * s, 0.25 * s]);
        if (opts.earTufts) {
          add(head, G.cone(0.09 * s, 0.36 * s, 5), opts.crestMat || skin, [sx * 0.28 * s, 0.38 * s, 0.02 * s], [-0.25, 0, -sx * 0.42]);
        }
      }
      if (opts.crest) {
        for (let i = 0; i < 4; i++) {
          add(head, G.cone(0.06 * s, 0.34 * s, 5), opts.crestMat || beakMat, [0, 0.42 * s - i * 0.04 * s, (0.1 - i * 0.12) * s], [-0.6 - i * 0.18, 0, 0]);
        }
      }
      return { head, jaw };
    }

    /* ---- Sculpted Humanoid Head (Helms, Hoods, Crowns, Hats, Skulls, Cyclops, Tentacles, Snakes) ---- */
    function makeHumanoidHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const accent = opts.accentMat || skin;
      const eyeM = opts.eyeMat || mat(0xffe088, { emissive: 0xffaa22, emissiveIntensity: 0.7 });

      if (opts.skull) {
        add(head, G.sphere(0.28 * s, 10, 8), skin, [0, 0.12 * s, 0], null, [0.95, 1.05, 1.0]);
        const socketM = mat(0x0b080a, { rough: 0.9 });
        for (const sx of [-1, 1]) {
          add(head, G.sphere(0.08 * s, 7, 6), socketM, [sx * 0.10 * s, 0.13 * s, 0.23 * s]);
          add(head, G.sphere(0.038 * s, 6, 5), eyeM, [sx * 0.10 * s, 0.13 * s, 0.27 * s]);
        }
        const jaw = grp('jaw');
        jaw.position.set(0, -0.06 * s, 0.04 * s);
        add(jaw, G.box(0.24 * s, 0.12 * s, 0.24 * s), skin, [0, -0.05 * s, 0.06 * s]);
        head.add(jaw);
        if (opts.crownMat) addCrown(head, opts.crownMat, s);
        if (opts.flameMat) {
          for (let i = 0; i < 6; i++) {
            const ang = (i / 6) * Math.PI * 2;
            add(head, G.cone(0.11 * s, 0.42 * s, 5), opts.flameMat, [Math.cos(ang) * 0.14 * s, 0.38 * s, Math.sin(ang) * 0.14 * s]);
          }
        }
        return { head, jaw };
      }

      // Standard head sphere
      add(head, G.sphere(0.28 * s, 10, 8), skin, [0, 0.10 * s, 0], null, [0.95, 1.06, 0.98]);
      const jaw = grp('jaw');
      jaw.position.set(0, -0.07 * s, 0.04 * s);
      add(jaw, G.box(0.22 * s, 0.10 * s, 0.20 * s), skin, [0, -0.04 * s, 0.06 * s]);
      head.add(jaw);

      if (opts.cyclops) {
        add(head, G.sphere(0.12 * s, 10, 8), mat(0xf6f0e4, { rough: 0.2 }), [0, 0.15 * s, 0.23 * s]);
        add(head, G.sphere(0.065 * s, 8, 6), eyeM, [0, 0.15 * s, 0.31 * s]);
      } else if (!opts.faceless) {
        for (const sx of [-1, 1]) {
          add(head, G.sphere(0.045 * s, 7, 6), eyeM, [sx * 0.10 * s, 0.14 * s, 0.25 * s]);
        }
      }

      if (opts.tusks) {
        const tm = mat(0xefe6cf, { rough: 0.35 });
        for (const sx of [-1, 1]) {
          add(jaw, G.cone(0.038 * s, 0.18 * s, 5), tm, [sx * 0.11 * s, 0.05 * s, 0.16 * s], [0.3, 0, -sx * 0.18]);
        }
      }
      if (opts.beardMat) {
        add(jaw, G.cone(0.20 * s, 0.46 * s, 6), opts.beardMat, [0, -0.22 * s, 0.09 * s], [Math.PI, 0, 0]);
      }
      if (opts.hairMat) {
        add(head, G.sphere(0.31 * s, 9, 7), opts.hairMat, [0, 0.18 * s, -0.06 * s], null, [1.0, 0.95, 1.05]);
      }
      if (opts.ears === 'pointed') {
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.06 * s, 0.30 * s, 5), skin, [sx * 0.32 * s, 0.12 * s, 0], [0, 0, -sx * 1.25]);
        }
      }
      if (opts.helm === 'knight') {
        add(head, G.cyl(0.30 * s, 0.32 * s, 0.56 * s, 10), accent, [0, 0.12 * s, 0]);
        add(head, G.box(0.36 * s, 0.06 * s, 0.08 * s), eyeM, [0, 0.14 * s, 0.28 * s]);
        if (opts.plumeMat) add(head, G.box(0.09 * s, 0.36 * s, 0.44 * s), opts.plumeMat, [0, 0.48 * s, -0.06 * s]);
      } else if (opts.helm === 'horned') {
        add(head, G.sphere(0.31 * s, 9, 7), accent, [0, 0.18 * s, 0], null, [1.02, 0.85, 1.02]);
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.065 * s, 0.44 * s, 6), opts.hornMat || mat(0xd8cbb0), [sx * 0.34 * s, 0.34 * s, 0.04 * s], [0.25, 0, -sx * 0.72]);
        }
      } else if (opts.helm === 'hood') {
        add(head, G.cone(0.38 * s, 0.68 * s, 8), accent, [0, 0.24 * s, -0.05 * s], [-0.28, 0, 0]);
        add(head, G.cyl(0.33 * s, 0.36 * s, 0.42 * s, 8), accent, [0, 0.08 * s, -0.03 * s]);
      } else if (opts.helm === 'wizardHat') {
        add(head, G.cyl(0.56 * s, 0.58 * s, 0.05 * s, 12), accent, [0, 0.32 * s, 0]);
        add(head, G.cone(0.30 * s, 0.72 * s, 9), accent, [0, 0.66 * s, -0.05 * s], [-0.2, 0, 0.08]);
      } else if (opts.helm === 'tricorn') {
        add(head, G.cyl(0.46 * s, 0.48 * s, 0.10 * s, 3), accent, [0, 0.36 * s, 0], [0, Math.PI / 3, 0]);
        add(head, G.cyl(0.24 * s, 0.28 * s, 0.22 * s, 8), accent, [0, 0.42 * s, 0]);
        if (opts.plumeMat) add(head, G.cone(0.08 * s, 0.42 * s, 5), opts.plumeMat, [0.24 * s, 0.54 * s, -0.10 * s], [-0.5, 0, -0.4]);
      } else if (opts.helm === 'mitre') {
        add(head, G.cone(0.28 * s, 0.62 * s, 4), accent, [0, 0.52 * s, 0], [0, Math.PI / 4, 0], [0.75, 1, 1.15]);
      } else if (opts.helm === 'turban') {
        add(head, G.sphere(0.36 * s, 10, 8), accent, [0, 0.28 * s, 0], null, [1.08, 0.78, 1.08]);
        add(head, G.oct(0.09 * s, 0), eyeM, [0, 0.32 * s, 0.35 * s]);
      } else if (opts.helm === 'bandana') {
        add(head, G.cyl(0.30 * s, 0.30 * s, 0.16 * s, 9), accent, [0, 0.25 * s, 0]);
      } else if (opts.helm === 'crown') {
        addCrown(head, accent, s);
      }

      if (opts.horns) {
        const hm = opts.hornMat || mat(0x2a1a16, { rough: 0.45 });
        for (const sx of [-1, 1]) {
          add(head, G.cone(0.07 * s, 0.48 * s * (opts.hornScale || 1), 6), hm, [sx * 0.22 * s, 0.42 * s, -0.02 * s], [-0.4, 0, -sx * 0.45]);
        }
      }
      if (opts.haloMat) {
        add(head, G.torus(0.42 * s, 0.04 * s, 6, 18), opts.haloMat, [0, 0.56 * s, -0.04 * s], [Math.PI * 0.5, 0, 0]);
      }
      if (opts.tentacleFace) {
        // Mind flayer 4 writhing mouth tentacles
        for (let i = 0; i < 4; i++) {
          const ang = (i - 1.5) * 0.35;
          add(jaw, G.cyl(0.02 * s, 0.055 * s, 0.48 * s, 6), skin, [Math.sin(ang) * 0.16 * s, -0.22 * s, 0.18 * s + Math.cos(ang) * 0.05 * s], [0.25, 0, ang * 0.4]);
        }
      }
      if (opts.snakeHair) {
        const sm = opts.snakeMat || mat(0x3a6b35, { rough: 0.5 });
        for (let i = 0; i < 9; i++) {
          const ang = (i / 9) * Math.PI * 2;
          const sg = grp('snake_' + i);
          sg.position.set(Math.cos(ang) * 0.24 * s, 0.32 * s, Math.sin(ang) * 0.24 * s);
          sg.rotation.set(Math.sin(ang) * 0.6, 0, -Math.cos(ang) * 0.65);
          add(sg, G.cyl(0.028 * s, 0.042 * s, 0.45 * s, 6), sm, [0, 0.22 * s, 0]);
          add(sg, G.cone(0.05 * s, 0.14 * s, 5), sm, [0, 0.48 * s, 0.05 * s], [1.1, 0, 0]);
          head.add(sg);
        }
      }

      return { head, jaw };
    }

    function addCrown(parent, crownMat, s = 1) {
      add(parent, G.torus(0.26 * s, 0.04 * s, 6, 14), crownMat, [0, 0.36 * s, 0], [Math.PI / 2, 0, 0]);
      for (let i = 0; i < 6; i++) {
        const ang = (i / 6) * Math.PI * 2;
        add(parent, G.cone(0.045 * s, 0.19 * s, 4), crownMat, [Math.cos(ang) * 0.25 * s, 0.46 * s, Math.sin(ang) * 0.25 * s]);
      }
    }

    /* ---- Sculpted Weapons & Implements ---- */
    function makeWeapon(type, bladeMat, gripMat, scale = 1) {
      const w = grp('weapon_' + type);
      const s = scale;
      const bm = bladeMat || mat(0xb8c0cc, { metal: 0.8, rough: 0.28 });
      const gm = gripMat || mat(0x4a301c, { rough: 0.8 });

      switch (type) {
        case 'sword':
        case 'longsword':
          add(w, G.cyl(0.03 * s, 0.035 * s, 0.28 * s, 6), gm, [0, 0, 0]);
          add(w, G.box(0.24 * s, 0.045 * s, 0.06 * s), gm, [0, 0.15 * s, 0]);
          add(w, G.box(0.08 * s, 0.92 * s, 0.028 * s), bm, [0, 0.62 * s, 0]);
          add(w, G.cone(0.052 * s, 0.16 * s, 4), bm, [0, 1.15 * s, 0]);
          break;
        case 'greatsword':
          add(w, G.cyl(0.038 * s, 0.042 * s, 0.38 * s, 6), gm, [0, 0, 0]);
          add(w, G.box(0.36 * s, 0.06 * s, 0.08 * s), gm, [0, 0.20 * s, 0]);
          add(w, G.box(0.13 * s, 1.38 * s, 0.036 * s), bm, [0, 0.92 * s, 0]);
          add(w, G.cone(0.085 * s, 0.24 * s, 4), bm, [0, 1.72 * s, 0]);
          break;
        case 'scimitar':
          add(w, G.cyl(0.03 * s, 0.03 * s, 0.24 * s, 6), gm, [0, 0, 0]);
          add(w, G.box(0.18 * s, 0.04 * s, 0.05 * s), gm, [0, 0.12 * s, 0]);
          add(w, G.box(0.09 * s, 0.55 * s, 0.025 * s), bm, [0.02 * s, 0.40 * s, 0], [0, 0, -0.14]);
          add(w, G.cone(0.075 * s, 0.45 * s, 4), bm, [0.14 * s, 0.80 * s, 0], [0, 0, -0.45]);
          break;
        case 'rapier':
          add(w, G.sphere(0.09 * s, 7, 6), gm, [0, 0.10 * s, 0]);
          add(w, G.cyl(0.012 * s, 0.024 * s, 1.05 * s, 5), bm, [0, 0.62 * s, 0]);
          break;
        case 'dagger':
          add(w, G.cyl(0.022 * s, 0.025 * s, 0.18 * s, 5), gm, [0, 0, 0]);
          add(w, G.cone(0.045 * s, 0.44 * s, 4), bm, [0, 0.30 * s, 0]);
          break;
        case 'axe':
        case 'battleaxe':
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.05 * s, 6), gm, [0, 0.42 * s, 0]);
          add(w, G.box(0.32 * s, 0.28 * s, 0.04 * s), bm, [0.16 * s, 0.82 * s, 0], [0, 0, 0.18]);
          break;
        case 'greataxe':
          add(w, G.cyl(0.042 * s, 0.048 * s, 1.55 * s, 7), gm, [0, 0.62 * s, 0]);
          add(w, G.box(0.46 * s, 0.44 * s, 0.05 * s), bm, [0.24 * s, 1.24 * s, 0], [0, 0, 0.12]);
          add(w, G.box(0.42 * s, 0.40 * s, 0.05 * s), bm, [-0.22 * s, 1.24 * s, 0], [0, 0, -0.12]);
          break;
        case 'spear':
        case 'pike':
          const pLen = type === 'pike' ? 2.1 : 1.55;
          add(w, G.cyl(0.028 * s, 0.032 * s, pLen * s, 6), gm, [0, pLen * 0.42 * s, 0]);
          add(w, G.cone(0.075 * s, 0.38 * s, 5), bm, [0, (pLen * 0.92 + 0.15) * s, 0]);
          break;
        case 'glaive':
        case 'halberd':
          add(w, G.cyl(0.034 * s, 0.036 * s, 1.75 * s, 6), gm, [0, 0.72 * s, 0]);
          add(w, G.box(0.18 * s, 0.56 * s, 0.035 * s), bm, [0.06 * s, 1.66 * s, 0], [0, 0, -0.14]);
          if (type === 'halberd') add(w, G.cone(0.06 * s, 0.32 * s, 4), bm, [-0.12 * s, 1.62 * s, 0], [0, 0, 1.4]);
          break;
        case 'trident':
        case 'pitchfork':
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.60 * s, 6), gm, [0, 0.65 * s, 0]);
          add(w, G.box(0.42 * s, 0.06 * s, 0.06 * s), bm, [0, 1.46 * s, 0]);
          for (const tx of [-0.18, 0, 0.18]) {
            add(w, G.cone(0.042 * s, (tx === 0 ? 0.48 : 0.38) * s, 5), bm, [tx * s, 1.68 * s, 0]);
          }
          break;
        case 'mace':
        case 'morningstar':
          add(w, G.cyl(0.032 * s, 0.036 * s, 0.85 * s, 6), gm, [0, 0.35 * s, 0]);
          add(w, G.dod(0.15 * s, 0), bm, [0, 0.86 * s, 0]);
          if (type === 'morningstar') {
            for (let i = 0; i < 6; i++) {
              const ang = (i / 6) * Math.PI * 2;
              add(w, G.cone(0.035 * s, 0.16 * s, 4), bm, [Math.cos(ang) * 0.18 * s, 0.86 * s, Math.sin(ang) * 0.18 * s], [0, 0, -Math.PI / 2]);
            }
          }
          break;
        case 'warhammer':
        case 'maul':
          const mLen = type === 'maul' ? 1.45 : 1.0;
          add(w, G.cyl(0.038 * s, 0.042 * s, mLen * s, 6), gm, [0, mLen * 0.44 * s, 0]);
          add(w, G.box((type === 'maul' ? 0.54 : 0.38) * s, (type === 'maul' ? 0.30 : 0.22) * s, (type === 'maul' ? 0.30 : 0.22) * s), bm, [0, mLen * 0.90 * s, 0]);
          break;
        case 'flail':
          add(w, G.cyl(0.03 * s, 0.035 * s, 0.65 * s, 6), gm, [0, 0.25 * s, 0]);
          add(w, G.cyl(0.015 * s, 0.015 * s, 0.36 * s, 5), bm, [0.10 * s, 0.52 * s, 0.10 * s], [0.6, 0, -0.5]);
          add(w, G.ico(0.14 * s, 0), bm, [0.22 * s, 0.44 * s, 0.24 * s]);
          break;
        case 'club':
        case 'greatclub':
          const cMul = type === 'greatclub' ? 1.55 : 1.0;
          add(w, G.cyl(0.11 * s * cMul, 0.035 * s * cMul, 0.95 * s * cMul, 7), gm, [0, 0.42 * s * cMul, 0]);
          break;
        case 'whip':
          for (let i = 0; i < 6; i++) {
            add(w, G.cyl(0.022 * s, 0.028 * s, 0.28 * s, 5), bm, [Math.sin(i * 0.7) * 0.12 * s, (0.15 + i * 0.22) * s, i * 0.09 * s], [0.45, 0, Math.cos(i * 0.7) * 0.35]);
          }
          break;
        case 'bow':
          add(w, G.torus(0.52 * s, 0.032 * s, 6, 14), gm, [-0.15 * s, 0.1 * s, 0], [0, 0, -Math.PI * 0.5], [1, 0.65, 1]);
          add(w, G.cyl(0.008 * s, 0.008 * s, 0.95 * s, 4), bm, [-0.08 * s, 0.1 * s, 0]);
          break;
        case 'crossbow':
          add(w, G.box(0.08 * s, 0.09 * s, 0.65 * s), gm, [0, 0.08 * s, 0.22 * s]);
          add(w, G.box(0.64 * s, 0.05 * s, 0.06 * s), bm, [0, 0.10 * s, 0.46 * s]);
          break;
        case 'staff':
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.78 * s, 7), gm, [0, 0.72 * s, 0]);
          add(w, G.oct(0.14 * s, 0), bm, [0, 1.68 * s, 0]);
          add(w, G.torus(0.18 * s, 0.024 * s, 6, 12), gm, [0, 1.68 * s, 0]);
          break;
        case 'wand':
          add(w, G.cyl(0.014 * s, 0.026 * s, 0.56 * s, 6), gm, [0, 0.24 * s, 0]);
          add(w, G.oct(0.055 * s, 0), bm, [0, 0.55 * s, 0]);
          break;
        case 'shield':
          add(w, G.cyl(0.42 * s, 0.38 * s, 0.07 * s, 8), bm, [0, 0, 0.08 * s], [Math.PI * 0.5, 0, 0]);
          add(w, G.sphere(0.11 * s, 7, 6), gm, [0, 0, 0.13 * s]);
          break;
        case 'scythe':
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.75 * s, 6), gm, [0, 0.72 * s, 0]);
          add(w, G.box(0.68 * s, 0.12 * s, 0.03 * s), bm, [0.30 * s, 1.56 * s, 0], [0, 0, -0.22]);
          add(w, G.cone(0.07 * s, 0.34 * s, 4), bm, [0.64 * s, 1.44 * s, 0], [0, 0, -1.9]);
          break;
        case 'sickle':
          add(w, G.cyl(0.026 * s, 0.028 * s, 0.26 * s, 5), gm, [0, 0, 0]);
          add(w, G.torus(0.18 * s, 0.032 * s, 5, 10), bm, [0.10 * s, 0.26 * s, 0], [0, 0, 0.4]);
          break;
        case 'harpoon':
          add(w, G.cyl(0.028 * s, 0.032 * s, 1.5 * s, 6), gm, [0, 0.62 * s, 0]);
          add(w, G.cone(0.09 * s, 0.38 * s, 5), bm, [0, 1.44 * s, 0]);
          add(w, G.cone(0.04 * s, 0.20 * s, 4), bm, [0.08 * s, 1.24 * s, 0], [0, 0, -2.5]);
          break;
        case 'pincerStaff':
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.55 * s, 6), gm, [0, 0.64 * s, 0]);
          add(w, G.cone(0.06 * s, 0.36 * s, 5), bm, [-0.14 * s, 1.54 * s, 0], [0, 0, 0.4]);
          add(w, G.cone(0.06 * s, 0.36 * s, 5), bm, [0.14 * s, 1.54 * s, 0], [0, 0, -0.4]);
          break;
        case 'lute':
          add(w, G.sphere(0.24 * s, 9, 7), gm, [0, 0.16 * s, 0], null, [0.95, 1.15, 0.55]);
          add(w, G.cyl(0.03 * s, 0.035 * s, 0.56 * s, 6), bm, [0, 0.58 * s, 0]);
          break;
        case 'tome':
          add(w, G.box(0.32 * s, 0.40 * s, 0.09 * s), gm, [0, 0.15 * s, 0.06 * s], [0.25, 0, 0]);
          add(w, G.box(0.26 * s, 0.34 * s, 0.10 * s), bm, [0, 0.15 * s, 0.06 * s], [0.25, 0, 0]);
          break;
        case 'orb':
          add(w, G.sphere(0.18 * s, 10, 8), bm, [0, 0.20 * s, 0.08 * s]);
          break;
        case 'chains':
          for (let i = 0; i < 6; i++) {
            add(w, G.torus(0.07 * s, 0.022 * s, 5, 10), bm, [0, (0.08 + i * 0.16) * s, i * 0.04 * s], [i % 2 === 0 ? 0 : Math.PI / 2, 0, 0]);
          }
          break;
        case 'pistol':
          add(w, G.box(0.06 * s, 0.16 * s, 0.10 * s), gm, [0, 0, 0], [0.3, 0, 0]);
          add(w, G.cyl(0.03 * s, 0.035 * s, 0.36 * s, 6), bm, [0, 0.09 * s, 0.16 * s], [Math.PI / 2, 0, 0]);
          break;
        case 'gythka':
          add(w, G.cyl(0.028 * s, 0.028 * s, 1.55 * s, 6), gm, [0, 0.42 * s, 0]);
          add(w, G.cone(0.11 * s, 0.36 * s, 4), bm, [0, 1.28 * s, 0]);
          add(w, G.cone(0.11 * s, 0.36 * s, 4), bm, [0, -0.44 * s, 0], [Math.PI, 0, 0]);
          break;
        default:
          add(w, G.cyl(0.04 * s, 0.04 * s, 0.7 * s, 6), bm, [0, 0.35 * s, 0]);
      }
      return w;
    }

    /* ========================================================================
       HIGH-CRAFT STRUCTURAL BUILDERS (Each monster passes unique silhouette,
       anatomy, proportions, horns/crests, limbs, weapons, and custom extras)
       ======================================================================== */

    /* ---- 1. DRAGON BUILDER (Distinct per species & per age!) ---- */
    function buildDragon(cfg) {
      const rig = createRig(cfg.name);
      const age = cfg.age || 'adult'; // wyrmling | young | adult | ancient
      const ageSpec = {
        wyrmling: { headS: 1.28, neckLen: 0.42, wingSpan: 1.45, tailSegs: 5, chestW: 0.78, hornMul: 0.65, spineMul: 0.65, bulk: 0.82 },
        young:    { headS: 1.05, neckLen: 0.65, wingSpan: 2.05, tailSegs: 6, chestW: 0.92, hornMul: 0.92, spineMul: 0.90, bulk: 0.95 },
        adult:    { headS: 0.95, neckLen: 0.85, wingSpan: 2.65, tailSegs: 7, chestW: 1.12, hornMul: 1.20, spineMul: 1.15, bulk: 1.12 },
        ancient:  { headS: 0.92, neckLen: 1.02, wingSpan: 3.15, tailSegs: 8, chestW: 1.32, hornMul: 1.55, spineMul: 1.42, bulk: 1.28 }
      }[age] || { headS: 1, neckLen: 0.8, wingSpan: 2.4, tailSegs: 6, chestW: 1.0, hornMul: 1, spineMul: 1, bulk: 1 };

      const skin = mat(cfg.color, { rough: cfg.metallic ? 0.30 : 0.62, metal: cfg.metallic ? 0.78 : 0.10, emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissiveIntensity || 0 });
      const belly = mat(cfg.bellyColor || cfg.color, { rough: cfg.metallic ? 0.35 : 0.55, metal: cfg.metallic ? 0.65 : 0.08 });
      const accent = mat(cfg.accentColor || cfg.color, { rough: 0.42, metal: cfg.metallic ? 0.82 : 0.15 });
      const wingMem = mat(cfg.wingColor || cfg.bellyColor || cfg.color, { rough: 0.72, metal: cfg.metallic ? 0.3 : 0.04, doubleSided: true, transparent: !!cfg.translucentWings, opacity: cfg.translucentWings ? 0.68 : 1 });
      const eyeM = mat(cfg.eyeColor || 0xffcc22, { emissive: cfg.eyeColor || 0xffaa00, emissiveIntensity: 0.95, rough: 0.15 });
      const hornM = mat(cfg.hornColor || 0x2a2420, { rough: 0.42, metal: cfg.metallic ? 0.6 : 0.12 });

      const bw = ageSpec.chestW * (cfg.widthMul || 1);
      const bl = 1.65 * (cfg.lenMul || 1);
      const bY = 1.05 * ageSpec.bulk;

      // Sculpted dragon chest + waist + haunches
      add(rig.body, G.sphere(0.56 * bw, 10, 8), skin, [0, bY + 0.12, 0.38 * bl], null, [1.0, 0.92, 1.15]);
      add(rig.body, G.cyl(0.42 * bw, 0.50 * bw, 0.75 * bl, 9), skin, [0, bY + 0.04, -0.02], [Math.PI / 2, 0, 0]);
      add(rig.body, G.sphere(0.48 * bw, 9, 7), skin, [0, bY + 0.05, -0.45 * bl], null, [0.95, 0.88, 1.1]);
      // Segmented belly armor plates
      for (let i = 0; i < 5; i++) {
        add(rig.body, G.box(0.54 * bw, 0.12, 0.24 * bl), belly, [0, bY - 0.30 * bw, (0.42 - i * 0.21) * bl]);
      }
      // Back ridge spines (count & height vary by species & age)
      const spineCount = cfg.spineCount || (age === 'ancient' ? 8 : age === 'adult' ? 6 : 4);
      for (let i = 0; i < spineCount; i++) {
        const z = (0.48 - (i / Math.max(1, spineCount - 1)) * 0.96) * bl;
        add(rig.body, G.cone(0.08 * ageSpec.spineMul, 0.38 * ageSpec.spineMul * (cfg.spineHeight || 1), 5), accent,
          [0, bY + 0.48 * bw, z], [-0.35, 0, 0], [0.55, 1, 1.3]);
      }

      // Articulated S-curve neck
      const neck = grp('neck');
      neck.position.set(0, bY + 0.26 * bw, 0.52 * bl);
      const nSegs = 4;
      const nLen = ageSpec.neckLen * (cfg.neckMul || 1);
      let curN = neck;
      for (let i = 0; i < nSegs; i++) {
        const frac = i / nSegs;
        const r = (0.30 - frac * 0.08) * bw;
        const seg = grp('neck_' + i);
        if (i > 0) seg.position.set(0, nLen * 0.34, nLen * 0.16);
        add(seg, G.cyl(r * 0.88, r, nLen * 0.42, 8), skin, [0, nLen * 0.16, nLen * 0.06], [0.35, 0, 0]);
        add(seg, G.cone(0.05 * ageSpec.spineMul, 0.24 * ageSpec.spineMul, 4), accent, [0, nLen * 0.16, -r * 0.9], [-0.9, 0, 0]);
        curN.add(seg);
        curN = seg;
      }
      rig.body.add(neck);
      rig.neck = neck;

      // Head + Jaw
      const { head, jaw } = makeJawedHead({
        scale: 0.72 * ageSpec.headS * (cfg.headScale || 1),
        skinMat: skin,
        accentMat: accent,
        eyeMat: eyeM,
        hornMat: hornM,
        hornStyle: cfg.hornStyle || 'swept',
        hornLen: (cfg.hornLen || 0.75) * ageSpec.hornMul,
        doubleHorns: age === 'adult' || age === 'ancient' || !!cfg.doubleHorns,
        chinSpikes: age === 'ancient' || !!cfg.chinSpikes,
        snoutLen: cfg.snoutLen || 0.82
      });
      head.position.set(0, nLen * 0.35, nLen * 0.22);
      curN.add(head);
      rig.head = head;
      rig.jaw = jaw;

      // 4 Articulated Legs (or 2 for Wyvern)
      const legLen = 0.96 * ageSpec.bulk;
      if (!cfg.wyvernLegs) {
        const fL = makeLimb(legLen, 0.18 * bw, 0.12 * bw, skin, { end: 'claw', clawMat: hornM, bendAngle: -0.25, bendZ: 0.08, name: 'leftArm' });
        const fR = makeLimb(legLen, 0.18 * bw, 0.12 * bw, skin, { end: 'claw', clawMat: hornM, bendAngle: -0.25, bendZ: 0.08, name: 'rightArm' });
        fL.position.set(-0.46 * bw, bY - 0.05, 0.42 * bl);
        fR.position.set(0.46 * bw, bY - 0.05, 0.42 * bl);
        rig.body.add(fL, fR);
        rig.leftArm = fL;
        rig.rightArm = fR;
      }
      const bL = makeLimb(legLen * 1.05, 0.21 * bw, 0.13 * bw, skin, { end: 'claw', clawMat: hornM, bendAngle: 0.32, bendZ: -0.1, name: 'leftLeg' });
      const bR = makeLimb(legLen * 1.05, 0.21 * bw, 0.13 * bw, skin, { end: 'claw', clawMat: hornM, bendAngle: 0.32, bendZ: -0.1, name: 'rightLeg' });
      bL.position.set(-0.44 * bw, bY - 0.02, -0.44 * bl);
      bR.position.set(0.44 * bw, bY - 0.02, -0.44 * bl);
      rig.body.add(bL, bR);
      rig.leftLeg = bL;
      rig.rightLeg = bR;

      // Wings
      const wStyle = cfg.wingStyle || 'dragon';
      const wSpan = ageSpec.wingSpan * (cfg.wingMul || 1);
      const wChord = wSpan * 0.56;
      const wL = makeWing(wStyle, wSpan, wChord, skin, wingMem, -1);
      const wR = makeWing(wStyle, wSpan, wChord, skin, wingMem, 1);
      wL.position.set(-0.36 * bw, bY + 0.34 * bw, 0.28 * bl);
      wR.position.set(0.36 * bw, bY + 0.34 * bw, 0.28 * bl);
      wL.rotation.set(0.18, 0.28, 0.12);
      wR.rotation.set(0.18, -0.28, -0.12);
      rig.body.add(wL, wR);
      rig.leftWing = wL;
      rig.rightWing = wR;

      // Articulated Tail
      const tail = makeChain(ageSpec.tailSegs, 0.28 * bw, 0.05 * bw, 0.36 * (cfg.tailMul || 1), skin, {
        dir: [0, -0.08, -1],
        spines: true,
        spineMat: accent,
        tip: cfg.tailTip || (age === 'ancient' ? 'spade' : 'none'),
        tipMat: hornM,
        curveX: 0.05,
        name: 'tail'
      });
      tail.position.set(0, bY, -0.56 * bl);
      rig.body.add(tail);
      rig.tail = tail;

      // Ancient extra crown plates / aura / ribs
      if (age === 'ancient') {
        for (const sx of [-1, 1]) {
          add(rig.body, G.box(0.28 * bw, 0.36 * bw, 0.55 * bl), accent, [sx * 0.54 * bw, bY + 0.22 * bw, 0.36 * bl], [0, 0, sx * 0.25]);
        }
      }
      if (cfg.extraFn) cfg.extraFn(rig, { skin, belly, accent, hornM, eyeM, bw, bl, bY });

      return finalize(rig, cfg.size || 'Large');
    }

    /* ---- 2. HUMANOID / GIANT / FIEND / UNDEAD BIPED BUILDER ---- */
    function buildHumanoid(cfg) {
      const rig = createRig(cfg.name);
      const skin = mat(cfg.skinColor || 0xc8a484, { rough: cfg.skinRough !== undefined ? cfg.skinRough : 0.72, metal: cfg.skinMetal || 0.05, transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.58 : 1, emissive: cfg.skinEmissive || 0x000000, emissiveIntensity: cfg.skinEmissive ? 0.45 : 0 });
      const armor = mat(cfg.armorColor || 0x524a42, { rough: cfg.armorRough !== undefined ? cfg.armorRough : 0.45, metal: cfg.armorMetal !== undefined ? cfg.armorMetal : 0.45, transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.65 : 1 });
      const cloth = mat(cfg.clothColor || cfg.armorColor || 0x423028, { rough: 0.85, metal: 0.04, doubleSided: true, transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.6 : 1 });
      const accent = mat(cfg.accentColor || 0xc8a040, { rough: 0.35, metal: 0.72 });
      const eyeM = mat(cfg.eyeColor || 0xffe490, { emissive: cfg.eyeColor || 0xffaa22, emissiveIntensity: 0.9, rough: 0.2 });

      const w = cfg.width || 1.0;
      const h = cfg.heightMul || 1.0;
      const hunch = cfg.hunch || 0;
      const legLen = 0.88 * h;
      const hipY = cfg.floating ? 1.15 : legLen;

      // Lower body: legs, robe skirt, serpentine tail, spider abdomen, or centaur horse body
      if (cfg.lowerBody === 'robe') {
        add(rig.body, G.cyl(0.24 * w, 0.44 * w, legLen * 1.05, 10), cloth, [0, hipY * 0.52, 0]);
        add(rig.body, G.cyl(0.26 * w, 0.46 * w, 0.14, 10), accent, [0, 0.12, 0]);
        // Subtle articulated feet stubs for walk sway
        const lL = grp('leftLeg'); lL.position.set(-0.15 * w, 0.25, 0);
        const lR = grp('rightLeg'); lR.position.set(0.15 * w, 0.25, 0);
        add(lL, G.box(0.14, 0.12, 0.26), armor, [0, -0.18, 0.08]);
        add(lR, G.box(0.14, 0.12, 0.26), armor, [0, -0.18, 0.08]);
        rig.body.add(lL, lR);
        rig.leftLeg = lL; rig.rightLeg = lR;
      } else if (cfg.lowerBody === 'ghostTail') {
        rig.floating = true;
        rig.flyHeight = cfg.flyHeight || 0.35;
        add(rig.body, G.cone(0.36 * w, 1.1 * h, 9), cloth, [0, hipY - 0.45, -0.06], [Math.PI + 0.16, 0, 0]);
        for (let i = 0; i < 4; i++) {
          const ang = (i / 4) * Math.PI * 2;
          add(rig.body, G.cone(0.10 * w, 0.65 * h, 5), cloth, [Math.cos(ang) * 0.18 * w, hipY - 0.65, Math.sin(ang) * 0.18 * w], [Math.PI + 0.2, 0, 0]);
        }
      } else if (cfg.lowerBody === 'serpent') {
        const sTail = makeChain(7, 0.34 * w, 0.07 * w, 0.36, cfg.serpentMat || skin, { dir: [0, -0.15, -1], curveY: 0.22, spines: !!cfg.tailSpines, spineMat: accent, name: 'tail' });
        sTail.position.set(0, hipY * 0.65, -0.05);
        rig.body.add(sTail);
        rig.tail = sTail;
        add(rig.body, G.cyl(0.28 * w, 0.36 * w, hipY * 0.72, 9), cfg.serpentMat || skin, [0, hipY * 0.38, 0]);
      } else if (cfg.lowerBody === 'centaur' || cfg.lowerBody === 'lamia') {
        const coat = mat(cfg.horseColor || 0x7c4f2b, { rough: 0.75 });
        const hoof = mat(0x221a14, { rough: 0.5 });
        add(rig.body, G.cyl(0.36 * w, 0.38 * w, 1.35 * w, 10), coat, [0, hipY + 0.05, -0.58 * w], [Math.PI / 2, 0, 0]);
        add(rig.body, G.sphere(0.38 * w, 9, 7), coat, [0, hipY + 0.06, -1.16 * w]);
        add(rig.body, G.sphere(0.36 * w, 9, 7), coat, [0, hipY + 0.06, -0.02]);
        const coords = [[-0.25 * w, 0.02, 'leftLeg'], [0.25 * w, 0.02, 'rightLeg'], [-0.25 * w, -1.15 * w, 'backL'], [0.25 * w, -1.15 * w, 'backR']];
        coords.forEach(([lx, lz, nm], idx) => {
          const lg = makeLimb(legLen, 0.12 * w, 0.08 * w, coat, { end: cfg.lowerBody === 'lamia' ? 'paw' : 'hoof', clawMat: hoof, name: nm });
          lg.position.set(lx, hipY, lz);
          rig.body.add(lg);
          if (idx === 0) rig.leftLeg = lg;
          else if (idx === 1) rig.rightLeg = lg;
          else rig.extraLegs.push(lg);
        });
        const hTail = makeChain(4, 0.08 * w, 0.04 * w, 0.22, accent, { dir: [0, -0.6, -0.8], name: 'tail' });
        hTail.position.set(0, hipY + 0.14, -1.36 * w);
        rig.body.add(hTail);
        rig.tail = hTail;
      } else if (cfg.lowerBody === 'spider') {
        const chit = mat(cfg.spiderColor || 0x1d1824, { rough: 0.45, metal: 0.2 });
        add(rig.body, G.sphere(0.68 * w, 10, 8), chit, [0, hipY + 0.08, -0.85 * w], null, [0.95, 0.85, 1.25]);
        add(rig.body, G.sphere(0.42 * w, 9, 7), chit, [0, hipY + 0.05, -0.10]);
        for (let i = 0; i < 4; i++) {
          for (const sx of [-1, 1]) {
            const spLeg = grp(`spiderLeg_${sx}_${i}`);
            spLeg.position.set(sx * 0.34 * w, hipY + 0.08, (-0.05 - i * 0.28) * w);
            add(spLeg, G.cyl(0.055 * w, 0.065 * w, 0.82 * w, 6), chit, [sx * 0.34 * w, 0.18 * w, 0], [0, 0, -sx * 1.15]);
            add(spLeg, G.cyl(0.025 * w, 0.052 * w, 1.05 * w, 6), chit, [sx * 0.72 * w, -0.26 * w, 0], [0, 0, sx * 0.22]);
            rig.body.add(spLeg);
            rig.extraLegs.push(spLeg);
          }
        }
      } else {
        // Standard bipedal legs
        const lL = makeLimb(legLen, 0.14 * w, 0.095 * w, cfg.skeletal ? skin : armor, { end: cfg.footEnd || 'boot', clawMat: cloth, bendAngle: cfg.digitigrade ? 0.35 : 0, name: 'leftLeg' });
        const lR = makeLimb(legLen, 0.14 * w, 0.095 * w, cfg.skeletal ? skin : armor, { end: cfg.footEnd || 'boot', clawMat: cloth, bendAngle: cfg.digitigrade ? 0.35 : 0, name: 'rightLeg' });
        lL.position.set(-0.19 * w, hipY, 0);
        lR.position.set(0.19 * w, hipY, 0);
        rig.body.add(lL, lR);
        rig.leftLeg = lL;
        rig.rightLeg = lR;
      }

      // Upper Torso
      const torsoH = 0.68 * h;
      const torsoY = hipY + torsoH * 0.52;
      const torsoGroup = grp('torso');
      torsoGroup.position.set(0, hipY, 0);
      torsoGroup.rotation.x = hunch;
      rig.body.add(torsoGroup);

      if (cfg.skeletal) {
        add(torsoGroup, G.cyl(0.07 * w, 0.07 * w, torsoH, 6), skin, [0, torsoH * 0.5, -0.04]);
        for (let r = 0; r < 4; r++) {
          add(torsoGroup, G.torus(0.20 * w, 0.032 * w, 5, 10), skin, [0, torsoH * (0.34 + r * 0.16), 0.02], [Math.PI * 0.48, 0, 0], [1.15, 0.78, 1]);
        }
        add(torsoGroup, G.box(0.36 * w, 0.14, 0.22 * w), skin, [0, 0.08, 0]);
      } else {
        add(torsoGroup, G.cyl(0.31 * w, 0.23 * w, torsoH, 9), armor, [0, torsoH * 0.52, 0], null, [1.12, 1, 0.78]);
        if (cfg.bellyBulge) {
          add(torsoGroup, G.sphere(0.34 * w, 9, 7), skin, [0, torsoH * 0.34, 0.10 * w], null, [1.1, 0.9, 1.0]);
        }
        // Belt / Sash
        add(torsoGroup, G.cyl(0.255 * w, 0.255 * w, 0.10, 9), accent, [0, 0.10, 0], null, [1.12, 1, 0.82]);
      }

      if (cfg.cape) {
        add(torsoGroup, G.box(0.68 * w, (torsoH + legLen * 0.72), 0.06), cloth, [0, torsoH * 0.16, -0.24 * w], [0.16, 0, 0]);
        if (cfg.collar) {
          add(torsoGroup, G.cyl(0.34 * w, 0.26 * w, 0.26, 8, 1), cloth, [0, torsoH + 0.08, -0.08], [0.2, 0, 0]);
        }
      }
      if (cfg.pauldrons) {
        for (const sx of [-1, 1]) {
          add(torsoGroup, G.sphere(0.19 * w, 8, 6), accent, [sx * 0.42 * w, torsoH * 0.92, 0], null, [1.15, 0.75, 1.0]);
          if (cfg.spikedPauldrons) {
            add(torsoGroup, G.cone(0.05 * w, 0.26 * w, 5), accent, [sx * 0.52 * w, torsoH * 1.06, 0], [0, 0, -sx * 0.6]);
          }
        }
      }

      // Arms
      const armLen = (cfg.armLenMul || 1) * 0.76 * h;
      const armEnd = cfg.armEnd || 'hand';
      const aL = makeLimb(armLen, 0.115 * w, 0.085 * w, cfg.bareArms ? skin : armor, { lowerMat: skin, end: armEnd, clawMat: accent, name: 'leftArm' });
      const aR = makeLimb(armLen, 0.115 * w, 0.085 * w, cfg.bareArms ? skin : armor, { lowerMat: skin, end: armEnd, clawMat: accent, name: 'rightArm' });
      aL.position.set(-0.40 * w, torsoH * 0.90, 0);
      aR.position.set(0.40 * w, torsoH * 0.90, 0);
      aL.rotation.set(cfg.leftArmPose ? cfg.leftArmPose[0] : -0.25, 0, 0.15);
      aR.rotation.set(cfg.rightArmPose ? cfg.rightArmPose[0] : -0.42, 0, -0.15);
      torsoGroup.add(aL, aR);
      rig.leftArm = aL;
      rig.rightArm = aR;

      // Extra Arms (Marilith 6 arms, Thri-kreen 4 arms, Glabrezu 4 arms, etc.)
      if (cfg.extraArmPairs) {
        for (let p = 0; p < cfg.extraArmPairs; p++) {
          for (const sx of [-1, 1]) {
            const ea = makeLimb(armLen * 0.92, 0.095 * w, 0.07 * w, skin, { end: cfg.extraArmEnd || armEnd, clawMat: accent, name: `extraArm_${p}_${sx}` });
            ea.position.set(sx * 0.36 * w, torsoH * (0.68 - p * 0.20), 0.04);
            ea.rotation.set(-0.45 - p * 0.15, 0, -sx * (0.38 + p * 0.12));
            if (cfg.extraWeapon) {
              const ew = makeWeapon(cfg.extraWeapon, mat(cfg.weaponColor || 0xc8d0da, { metal: 0.8, rough: 0.25 }), accent, 0.85 * h);
              ew.position.set(0, -armLen * 0.92, 0.06);
              ew.rotation.x = Math.PI * 0.42;
              ea.add(ew);
              rig.weapons.push(ew);
            }
            torsoGroup.add(ea);
            rig.extraArms.push(ea);
          }
        }
      }

      // Weapons in hands
      if (cfg.rightWeapon) {
        const rw = makeWeapon(cfg.rightWeapon, mat(cfg.weaponColor || 0xc4ccd6, { metal: 0.78, rough: 0.28, emissive: cfg.weaponGlow || 0x000000, emissiveIntensity: cfg.weaponGlow ? 0.75 : 0 }), accent, (cfg.weaponScale || 1) * h);
        rw.position.set(0, -armLen, 0.06);
        rw.rotation.set(Math.PI * 0.42, 0, 0);
        aR.add(rw);
        rig.weapons.push(rw);
      }
      if (cfg.leftWeapon) {
        const lw = makeWeapon(cfg.leftWeapon, mat(cfg.leftWeaponColor || cfg.weaponColor || 0x9aa4b0, { metal: 0.72, rough: 0.32, emissive: cfg.leftWeaponGlow || 0x000000, emissiveIntensity: cfg.leftWeaponGlow ? 0.7 : 0 }), accent, (cfg.leftWeaponScale || cfg.weaponScale || 1) * h);
        lw.position.set(0, -armLen, 0.08);
        lw.rotation.set(cfg.leftWeapon === 'shield' ? 0 : Math.PI * 0.42, cfg.leftWeapon === 'shield' ? -0.35 : 0, 0);
        aL.add(lw);
        rig.weapons.push(lw);
      }

      // Head(s)
      const headScale = (cfg.headScale || 1) * (0.85 + w * 0.15);
      if (cfg.headType === 'beak') {
        const { head, jaw } = makeBeakedHead({ scale: headScale * 0.82, skinMat: skin, beakMat: accent, eyeMat: eyeM, earTufts: cfg.earTufts, crest: cfg.crest, crestMat: cloth });
        head.position.set(0, torsoH + 0.18 * h, 0.05);
        torsoGroup.add(head);
        rig.head = head; rig.jaw = jaw;
      } else if (cfg.headType === 'beast') {
        const { head, jaw } = makeJawedHead({
          scale: headScale * 0.65,
          skinMat: skin,
          accentMat: accent,
          eyeMat: eyeM,
          hornMat: mat(cfg.hornColor || 0xd6cab2, { rough: 0.4 }),
          hornStyle: cfg.hornStyle || 'ears',
          hornLen: cfg.hornLen || 0.75,
          snoutLen: cfg.snoutLen || 0.68
        });
        head.position.set(0, torsoH + 0.20 * h, 0.08);
        torsoGroup.add(head);
        rig.head = head; rig.jaw = jaw;
      } else if (cfg.twoHeads) {
        for (const sx of [-1, 1]) {
          const { head, jaw } = makeHumanoidHead({ scale: headScale * 0.9, skinMat: skin, accentMat: armor, eyeMat: eyeM, tusks: cfg.tusks, hairMat: cloth });
          head.position.set(sx * 0.24 * w, torsoH + 0.18 * h, 0.04);
          torsoGroup.add(head);
          if (sx < 0) { rig.head = head; rig.jaw = jaw; }
          else rig.extraHeads.push(head);
        }
      } else {
        const { head, jaw } = makeHumanoidHead({
          scale: headScale,
          skinMat: skin,
          accentMat: cfg.helmColor ? mat(cfg.helmColor, { rough: 0.4, metal: cfg.helmMetal || 0.5 }) : accent,
          eyeMat: eyeM,
          skull: cfg.skull,
          crownMat: cfg.crown ? accent : null,
          flameMat: cfg.headFlame ? mat(cfg.headFlame, { emissive: cfg.headFlame, emissiveIntensity: 1.0 }) : null,
          cyclops: cfg.cyclops,
          faceless: cfg.faceless,
          tusks: cfg.tusks,
          beardMat: cfg.beardColor ? mat(cfg.beardColor, { rough: 0.85, emissive: cfg.beardGlow || 0x000000, emissiveIntensity: cfg.beardGlow ? 0.85 : 0 }) : null,
          hairMat: cfg.hairColor ? mat(cfg.hairColor, { rough: 0.82 }) : null,
          ears: cfg.ears,
          helm: cfg.helm,
          plumeMat: cfg.plumeColor ? mat(cfg.plumeColor, { rough: 0.7 }) : null,
          horns: cfg.horns,
          hornScale: cfg.hornScale,
          hornMat: cfg.hornColor ? mat(cfg.hornColor, { rough: 0.45 }) : null,
          haloMat: cfg.halo ? mat(0xffe680, { emissive: 0xffcc33, emissiveIntensity: 1.0 }) : null,
          tentacleFace: cfg.tentacleFace,
          snakeHair: cfg.snakeHair,
          snakeMat: cfg.snakeColor ? mat(cfg.snakeColor, { rough: 0.5 }) : null
        });
        head.position.set(0, torsoH + 0.18 * h, 0.02);
        torsoGroup.add(head);
        rig.head = head; rig.jaw = jaw;
      }

      // Optional Wings
      if (cfg.wings) {
        const wSpan = (cfg.wingSpan || 1.65) * h;
        const wBone = mat(cfg.wingBoneColor || cfg.wingColor || cfg.skinColor || 0x554444, { rough: 0.55 });
        const wMem = mat(cfg.wingColor || 0x884444, { rough: 0.65, doubleSided: true, transparent: cfg.wings === 'insect' || cfg.wings === 'energy', opacity: cfg.wings === 'insect' ? 0.62 : (cfg.wings === 'energy' ? 0.82 : 1), emissive: cfg.wingGlow || 0x000000, emissiveIntensity: cfg.wingGlow ? 0.8 : 0 });
        const wL = makeWing(cfg.wings, wSpan, wSpan * 0.58, wBone, wMem, -1);
        const wR = makeWing(cfg.wings, wSpan, wSpan * 0.58, wBone, wMem, 1);
        wL.position.set(-0.22 * w, torsoH * 0.82, -0.18 * w);
        wR.position.set(0.22 * w, torsoH * 0.82, -0.18 * w);
        wL.rotation.set(0.12, 0.25, 0);
        wR.rotation.set(0.12, -0.25, 0);
        torsoGroup.add(wL, wR);
        rig.leftWing = wL; rig.rightWing = wR;
      }

      // Optional Tail
      if (cfg.tail && cfg.lowerBody !== 'serpent') {
        const t = makeChain(cfg.tailSegs || 5, 0.11 * w, 0.03 * w, 0.26 * h, cfg.tailColor ? mat(cfg.tailColor) : skin, {
          dir: [0, -0.15, -1],
          tip: cfg.tailTip || 'spade',
          tipMat: accent,
          spines: !!cfg.tailSpines,
          name: 'tail'
        });
        t.position.set(0, hipY + 0.08, -0.18 * w);
        rig.body.add(t);
        rig.tail = t;
      }

      if (cfg.floating) {
        rig.floating = true;
        rig.flyHeight = cfg.flyHeight || 0.35;
      }
      if (cfg.extraFn) cfg.extraFn(rig, torsoGroup, { skin, armor, cloth, accent, eyeM, w, h, hipY, torsoH });

      return finalize(rig, cfg.size || 'Medium');
    }

    /* ---- 3. QUADRUPED / MONSTROSITY / BEAST BUILDER ---- */
    function buildQuadruped(cfg) {
      const rig = createRig(cfg.name);
      const skin = mat(cfg.skinColor || 0x6b523b, { rough: cfg.rough !== undefined ? cfg.rough : 0.72, metal: cfg.metal || 0.06, emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissive ? 0.5 : 0 });
      const accent = mat(cfg.accentColor || cfg.skinColor || 0x4a3828, { rough: 0.55, metal: cfg.accentMetal || 0.1 });
      const eyeM = mat(cfg.eyeColor || 0xffcc22, { emissive: cfg.eyeColor || 0xffaa00, emissiveIntensity: 0.9, rough: 0.2 });

      const bw = cfg.width || 1.0;
      const bl = cfg.length || 1.5;
      const legLen = cfg.legLen || 0.85;
      const bY = legLen + 0.18;

      // Body barrel + shoulders + haunches
      add(rig.body, G.cyl(0.36 * bw, 0.42 * bw, bl * 0.76, 10), skin, [0, bY, 0], [Math.PI / 2, 0, 0]);
      add(rig.body, G.sphere(0.44 * bw, 9, 8), skin, [0, bY + 0.04, bl * 0.34]);
      add(rig.body, G.sphere(0.39 * bw, 9, 8), skin, [0, bY + 0.02, -bl * 0.36]);

      if (cfg.shell) {
        add(rig.body, G.sphere(0.68 * bw, 12, 8), accent, [0, bY + 0.22, -0.05], null, [1.05, 0.72, 1.38]);
      }
      if (cfg.armorPlates) {
        for (let i = 0; i < 4; i++) {
          add(rig.body, G.box(0.86 * bw, 0.16, 0.28 * bl), accent, [0, bY + 0.36 * bw, (0.32 - i * 0.22) * bl]);
        }
      }
      if (cfg.dorsalFin) {
        add(rig.body, G.cone(0.18 * bw, 0.65 * bw, 4), accent, [0, bY + 0.56 * bw, 0.12], [-0.4, 0, 0], [0.35, 1, 1.6]);
      }

      // Legs (4, 6, or 8!)
      const pairs = cfg.legPairs || 2;
      for (let p = 0; p < pairs; p++) {
        const z = bl * (0.36 - (p / Math.max(1, pairs - 1)) * 0.74);
        for (const sx of [-1, 1]) {
          const lg = makeLimb(legLen, 0.13 * bw, 0.09 * bw, skin, { end: cfg.footEnd || 'paw', clawMat: accent, bendAngle: p === 0 ? -0.18 : 0.22, name: `leg_${p}_${sx}` });
          lg.position.set(sx * 0.36 * bw, bY - 0.05, z);
          rig.body.add(lg);
          if (p === 0 && sx < 0) rig.leftArm = lg;
          else if (p === 0 && sx > 0) rig.rightArm = lg;
          else if (p === pairs - 1 && sx < 0) rig.leftLeg = lg;
          else if (p === pairs - 1 && sx > 0) rig.rightLeg = lg;
          else rig.extraLegs.push(lg);
        }
      }

      // Neck & Head(s)
      const neck = grp('neck');
      neck.position.set(0, bY + 0.16 * bw, bl * 0.44);
      add(neck, G.cyl(0.22 * bw, 0.30 * bw, 0.48 * (cfg.neckLen || 1), 8), skin, [0, 0.20 * (cfg.neckLen || 1), 0.14], [0.45, 0, 0]);
      rig.body.add(neck);
      rig.neck = neck;

      const headCount = cfg.headCount || 1;
      for (let hi = 0; hi < headCount; hi++) {
        const hx = headCount > 1 ? (hi - (headCount - 1) * 0.5) * 0.48 * bw : 0;
        let hRes;
        if (cfg.headType === 'beak') {
          hRes = makeBeakedHead({ scale: (cfg.headScale || 0.78) * bw, skinMat: skin, beakMat: accent, eyeMat: eyeM, earTufts: cfg.earTufts, crest: cfg.crest });
        } else if (cfg.headType === 'humanoid') {
          hRes = makeHumanoidHead({ scale: (cfg.headScale || 0.85) * bw, skinMat: mat(cfg.faceColor || 0xd4b08c), accentMat: accent, eyeMat: eyeM, helm: cfg.helm, hairMat: accent });
        } else {
          hRes = makeJawedHead({
            scale: (cfg.headScale || 0.72) * bw,
            skinMat: hi === 1 && cfg.secondHeadColor ? mat(cfg.secondHeadColor) : skin,
            accentMat: accent,
            eyeMat: eyeM,
            hornMat: mat(cfg.hornColor || 0xd8cdb8, { rough: 0.4 }),
            hornStyle: (cfg.headHorns && cfg.headHorns[hi]) || cfg.hornStyle || 'ears',
            hornLen: cfg.hornLen || 0.75,
            snoutLen: cfg.snoutLen || 0.72
          });
        }
        hRes.head.position.set(hx, 0.38 * (cfg.neckLen || 1), 0.30);
        neck.add(hRes.head);
        if (hi === 0) { rig.head = hRes.head; rig.jaw = hRes.jaw; }
        else rig.extraHeads.push(hRes.head);
      }

      // Wings
      if (cfg.wings) {
        const wSpan = cfg.wingSpan || 2.1;
        const wMem = mat(cfg.wingColor || cfg.accentColor || 0x886644, { rough: 0.68, doubleSided: true });
        const wL = makeWing(cfg.wings, wSpan, wSpan * 0.55, skin, wMem, -1);
        const wR = makeWing(cfg.wings, wSpan, wSpan * 0.55, skin, wMem, 1);
        wL.position.set(-0.34 * bw, bY + 0.32 * bw, bl * 0.20);
        wR.position.set(0.34 * bw, bY + 0.32 * bw, bl * 0.20);
        wL.rotation.set(0.15, 0.25, 0.1);
        wR.rotation.set(0.15, -0.25, -0.1);
        rig.body.add(wL, wR);
        rig.leftWing = wL; rig.rightWing = wR;
      }

      // Tail
      if (cfg.tail !== false) {
        const tail = makeChain(cfg.tailSegs || 5, 0.15 * bw, 0.04 * bw, 0.28, skin, {
          dir: [0, cfg.tailUp ? 0.25 : -0.12, -1],
          tip: cfg.tailTip || 'none',
          tipMat: accent,
          spines: !!cfg.tailSpines,
          name: 'tail'
        });
        tail.position.set(0, bY + 0.06, -bl * 0.46);
        rig.body.add(tail);
        rig.tail = tail;
      }

      // Shoulder Tentacles (e.g., Displacer Beast!)
      if (cfg.shoulderTentacles) {
        for (const sx of [-1, 1]) {
          const tent = makeChain(6, 0.09 * bw, 0.04 * bw, 0.28, skin, {
            dir: [sx * 0.35, 0.45, 0.55],
            tip: cfg.tentacleTip || 'pad',
            tipMat: accent,
            clawMat: mat(0xe6dfd0),
            name: sx < 0 ? 'tentacle_L' : 'tentacle_R'
          });
          tent.position.set(sx * 0.36 * bw, bY + 0.32 * bw, bl * 0.26);
          rig.body.add(tent);
          rig.tentacles.push(tent);
        }
      }

      if (cfg.extraFn) cfg.extraFn(rig, { skin, accent, eyeM, bw, bl, bY });

      return finalize(rig, cfg.size || 'Large');
    }

    /* ---- 4. FINALIZE: Auto-Ground, Normalize to Size Category, Attach Rig Metadata ---- */
    function finalize(rig, sizeCategory) {
      rig.sizeCategory = sizeCategory || 'Medium';
      rig.root.updateMatrixWorld(true);
      const box = new THREE.Box3().setFromObject(rig.root);
      const size = new THREE.Vector3();
      const center = new THREE.Vector3();
      box.getSize(size);
      box.getCenter(center);

      const maxDim = Math.max(size.y, size.x * 0.72, size.z * 0.72, 0.01);
      const targetH = SIZE_TARGET_HEIGHT[rig.sizeCategory] || 1.92;
      const scaleFactor = targetH / maxDim;

      rig.body.scale.multiplyScalar(scaleFactor);
      rig.root.updateMatrixWorld(true);
      const box2 = new THREE.Box3().setFromObject(rig.root);
      const center2 = new THREE.Vector3();
      const size2 = new THREE.Vector3();
      box2.getCenter(center2);
      box2.getSize(size2);

      // Center X/Z and place feet flush on y = 0 (or hover at flyHeight)
      rig.body.position.x -= center2.x;
      rig.body.position.z -= center2.z;
      const lift = rig.floating ? (rig.flyHeight || 0.45) : 0;
      rig.body.position.y -= (box2.min.y - lift);

      rig.baseBodyPos = rig.body.position.clone();
      rig.height = size2.y + lift;
      rig.radius = Math.max(size2.x, size2.z) * 0.5;
      rig.root.userData.rig = rig;
      return rig.root;
    }

    return {
      THREE,
      G,
      mat,
      grp,
      add,
      createRig,
      makeLimb,
      makeChain,
      makeWing,
      makeJawedHead,
      makeBeakedHead,
      makeHumanoidHead,
      addCrown,
      makeWeapon,
      buildDragon,
      buildHumanoid,
      buildQuadruped,
      finalize
    };
  }

  global.ThreeKit = { createKit, SIZE_TARGET_HEIGHT };
  global.MONSTER_MODELS = global.MONSTER_MODELS || {};
})(window);
