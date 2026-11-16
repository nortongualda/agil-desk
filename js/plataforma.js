/* Ágil Desk: camada de plataforma (Supabase).
   Oferece ao app a mesma interface que ele usava no claude.ai
   (window.claude.use: db, assets, downloads, mcp), agora apoiada no
   Supabase (banco, arquivos e login), na BrasilAPI (CNPJ) e no
   programa de e-mail do usuário. */
(function () {
  const CFG = window.AGIL_CONFIG;
  const sb = window.supabase.createClient(CFG.url, CFG.key, {
    auth: { persistSession: true, autoRefreshToken: true }
  });
  window.SB = sb;
  window.AGIL_HOSTED = true;
  let liberar;
  window.agilPronto = new Promise(r => (liberar = r));

  /* ---------------- banco: documentos com caminho (colecao/id) ---------------- */
  const pai = p => p.split('/').slice(0, -1).join('/');
  const ultimo = p => p.split('/').pop();
  const ouvintes = new Map(); // colecao -> Set(fn)
  const snapDoc = (path, data) => ({
    id: ultimo(path), exists: data !== undefined && data !== null,
    data: () => (data == null ? undefined : JSON.parse(JSON.stringify(data))),
    metadata: { fromCache: false, hasPendingWrites: false }
  });
  const erro = e => ({ code: 'unavailable', message: (e && e.message) || String(e) });
  function avisar(col) { const s = ouvintes.get(col); if (s) s.forEach(fn => fn()); }
  function mesclar(a, b) {
    const o = { ...(a || {}) };
    for (const k of Object.keys(b)) {
      const v = b[k];
      o[k] = v && typeof v === 'object' && !Array.isArray(v) && o[k] && typeof o[k] === 'object' && !Array.isArray(o[k]) ? mesclar(o[k], v) : v;
    }
    return o;
  }
  function docRef(path) {
    const ref = {
      id: ultimo(path), path,
      async get() {
        const { data, error } = await sb.from('docs').select('data').eq('path', path).maybeSingle();
        if (error) throw erro(error);
        return snapDoc(path, data ? data.data : undefined);
      },
      async set(d) {
        const { error } = await sb.from('docs').upsert({ path, colecao: pai(path), data: d, atualizado: new Date().toISOString() });
        if (error) throw erro(error);
        avisar(pai(path));
      },
      async update(d) {
        const cur = await ref.get();
        if (!cur.exists) throw { code: 'invalid_argument', message: 'documento não existe' };
        await ref.set(mesclar(cur.data(), d));
      },
      async delete() {
        const { error } = await sb.from('docs').delete().eq('path', path);
        if (error) throw erro(error);
        avisar(pai(path));
      },
      onSnapshot(next, fail) {
        const col = pai(path);
        const run = () => ref.get().then(next, e => fail && fail(e));
        if (!ouvintes.has(col)) ouvintes.set(col, new Set());
        ouvintes.get(col).add(run); run();
        return () => ouvintes.get(col).delete(run);
      },
      collection: sub => colRef(path + '/' + sub)
    };
    return ref;
  }
  function colRef(path, ord, lim) {
    const q = {
      path,
      doc: id => docRef(path + '/' + (id || (Date.now().toString(36) + Math.random().toString(36).slice(2, 8)))),
      orderBy: (campo, dir) => colRef(path, { campo, dir: dir || 'asc' }, lim),
      limit: n => colRef(path, ord, n),
      where: () => q,
      async add(d) { const r = q.doc(); await r.set(d); return r; },
      async get() {
        const { data, error } = await sb.from('docs').select('path,data').eq('colecao', path);
        if (error) throw erro(error);
        let docs = (data || []).map(r => snapDoc(r.path, r.data));
        if (ord) docs.sort((a, b) => { const x = a.data()[ord.campo], y = b.data()[ord.campo]; const c = x < y ? -1 : x > y ? 1 : 0; return ord.dir === 'desc' ? -c : c; });
        if (lim) docs = docs.slice(0, lim);
        return { docs, size: docs.length, empty: !docs.length, docChanges: () => [], metadata: { fromCache: false, hasPendingWrites: false } };
      },
      onSnapshot(next, fail) {
        const run = () => q.get().then(next, e => fail && fail(e));
        if (!ouvintes.has(path)) ouvintes.set(path, new Set());
        ouvintes.get(path).add(run); run();
        return () => ouvintes.get(path).delete(run);
      }
    };
    return q;
  }
  const DB = { doc: docRef, collection: p => colRef(p) };
  // alterações feitas por outras pessoas chegam em tempo real
  let timers = {};
  sb.channel('docs-tempo-real')
    .on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, ev => {
      const col = (ev.new && ev.new.colecao) || (ev.old && ev.old.colecao);
      if (!col) { ouvintes.forEach((_, c) => avisar(c)); return; }
      clearTimeout(timers[col]); timers[col] = setTimeout(() => avisar(col), 300);
    })
    .subscribe();

  /* ---------------- arquivos (Supabase Storage) ---------------- */
  const BUCKET = 'anexos';
  const limpa = n => n.normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^\w.\-]+/g, '_').slice(-80);
  const ASSETS = {
    async upload(blob, opt) {
      const nome = blob.name || 'arquivo';
      const id = 'catalogo/' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6) + '-' + limpa(nome);
      const { error } = await sb.storage.from(BUCKET).upload(id, blob, { contentType: (opt && opt.type) || blob.type || 'application/octet-stream', upsert: false });
      if (error) throw { code: /size|large/i.test(error.message) ? 'too_large' : 'upstream_error', message: error.message };
      return { id, url: '/_blob/' + id, sizeBytes: blob.size, contentType: (opt && opt.type) || blob.type };
    },
    async delete(id) { const { error } = await sb.storage.from(BUCKET).remove([id]); if (error) throw erro(error); return { deleted: true }; },
    async list() { return { assets: [], usage: {} }; }
  };
  // o app lê arquivos pelo caminho /_blob/<id>
  const fetchOriginal = window.fetch.bind(window);
  window.fetch = async (url, o) => {
    if (typeof url === 'string' && url.startsWith('/_blob/')) {
      const id = decodeURIComponent(url.slice(7));
      const { data, error } = await sb.storage.from(BUCKET).download(id);
      if (error) return new Response(null, { status: 404 });
      return new Response(data, { status: 200 });
    }
    return fetchOriginal(url, o);
  };
  document.addEventListener('click', async e => {
    const a = e.target.closest && e.target.closest('a[href^="/_blob/"]');
    if (!a) return;
    e.preventDefault();
    const id = decodeURIComponent(a.getAttribute('href').slice(7));
    const { data, error } = await sb.storage.from(BUCKET).createSignedUrl(id, 600);
    if (!error) window.open(data.signedUrl, '_blank', 'noopener');
  }, true);

  /* ---------------- downloads ---------------- */
  const DOWN = {
    async save({ filename, data }) {
      const blob = data instanceof Blob ? data : new Blob([data]);
      const u = URL.createObjectURL(blob);
      const a = document.createElement('a'); a.href = u; a.download = filename; document.body.appendChild(a); a.click();
      setTimeout(() => { URL.revokeObjectURL(u); a.remove(); }, 4000);
      return { status: 'saved' };
    }
  };

  /* ---------------- integrações (antes eram conectores) ---------------- */
  async function consultaCnpj(cnpj) {
    const d = String(cnpj).replace(/\D/g, '');
    try {
      const r = await fetchOriginal('https://brasilapi.com.br/api/cnpj/v1/' + d);
      if (r.ok) return await r.json();
      if (r.status === 404) throw { code: 'tool_error', message: 'CNPJ não encontrado na Receita Federal' };
    } catch (e) { if (e && e.code) throw e; }
    const r2 = await fetchOriginal('https://publica.cnpj.ws/cnpj/' + d);
    if (!r2.ok) throw { code: 'server_unavailable', message: 'Serviço de consulta de CNPJ indisponível no momento' };
    const j = await r2.json(); const e = j.estabelecimento || {};
    return { razao_social: j.razao_social, nome_fantasia: e.nome_fantasia, descricao_situacao_cadastral: e.situacao_cadastral,
      municipio: e.cidade && e.cidade.nome, uf: e.estado && e.estado.sigla, cep: e.cep, logradouro: [e.tipo_logradouro, e.logradouro].filter(Boolean).join(' '),
      numero: e.numero, bairro: e.bairro, cnae_fiscal_descricao: e.atividade_principal && e.atividade_principal.descricao };
  }
  function textoPuro(html) { const d = document.createElement('div'); d.innerHTML = String(html).replace(/<br\s*\/?>/gi, '\n').replace(/<\/p>/gi, '\n\n'); return d.textContent.replace(/\n{3,}/g, '\n\n').trim(); }
  function abrirEmail({ to = [], cc = [], subject = '', body = '' }) {
    const q = [];
    if (cc.length) q.push('cc=' + encodeURIComponent(cc.join(';')));
    if (subject) q.push('subject=' + encodeURIComponent(subject));
    if (body) q.push('body=' + encodeURIComponent(textoPuro(body)));
    const a = document.createElement('a'); a.href = 'mailto:' + to.join(';') + (q.length ? '?' + q.join('&') : '');
    document.body.appendChild(a); a.click(); a.remove();
  }
  function carregar(src) { return new Promise((ok, no) => { const s = document.createElement('script'); s.src = src; s.onload = ok; s.onerror = () => no(new Error('não carregou ' + src)); document.head.appendChild(s); }); }
  async function minutaWord(nome, md) {
    if (!window.docx) await carregar('https://cdn.jsdelivr.net/npm/docx@8.5.0/build/index.umd.js');
    const { Document, Packer, Paragraph, TextRun, HeadingLevel, AlignmentType } = window.docx;
    const runs = t => t.split(/(\*\*[^*]+\*\*)/).filter(Boolean).map(p => /^\*\*/.test(p) ? new TextRun({ text: p.slice(2, -2), bold: true, font: 'Calibri', size: 22 }) : new TextRun({ text: p.replace(/_([^_]+)_/g, '$1'), font: 'Calibri', size: 22 }));
    const ps = [];
    for (const l of md.split('\n')) {
      if (!l.trim()) continue;
      if (/^# /.test(l)) ps.push(new Paragraph({ children: [new TextRun({ text: l.slice(2), bold: true, size: 28, font: 'Calibri' })], alignment: AlignmentType.CENTER, spacing: { after: 240 } }));
      else if (/^## /.test(l)) ps.push(new Paragraph({ children: [new TextRun({ text: l.slice(3), bold: true, size: 23, font: 'Calibri' })], spacing: { before: 240, after: 120 } }));
      else if (/^### /.test(l)) ps.push(new Paragraph({ children: [new TextRun({ text: l.slice(4), bold: true, size: 22, font: 'Calibri' })], spacing: { before: 160, after: 80 } }));
      else if (/^- /.test(l)) ps.push(new Paragraph({ children: runs(l.slice(2)), bullet: { level: 0 }, spacing: { after: 60 } }));
      else ps.push(new Paragraph({ children: runs(l), alignment: AlignmentType.JUSTIFIED, spacing: { after: 120 } }));
    }
    const doc = new Document({ sections: [{ properties: { page: { margin: { top: 1134, bottom: 1134, left: 1418, right: 1134 } } }, children: ps }] });
    const blob = await Packer.toBlob(doc);
    await DOWN.save({ filename: nome.replace(/[\\/:*?"<>|]/g, '') + '.docx', data: blob });
  }
  const MCP = {
    async callTool(server, tool, input) {
      if (server === 'CNPJ') return { payload: await consultaCnpj(input.cnpj) };
      if (server === 'Microsoft 365') { abrirEmail(input); return { payload: { aberto: true } }; }
      if (server === 'Claude Docs') { const c = input.container.create; await minutaWord(c.name, c.doc.markdown); return { payload: { created: true, url: '' } }; }
      throw { code: 'server_not_connected', message: 'Integração não disponível' };
    },
    async listTools() { return { servers: [] }; }
  };

  window.claude = {
    use: async n => ({ db: DB, assets: ASSETS, downloads: DOWN, mcp: MCP }[n] || null)
  };

  /* ---------------- login ---------------- */
  const css = `#login{position:fixed;inset:0;z-index:200;display:flex;align-items:center;justify-content:center;background:linear-gradient(135deg,#0C2B44,#0b4f8a)}
  #login .bx{background:#fff;border-radius:16px;padding:34px 34px 28px;width:min(400px,92vw);box-shadow:0 20px 60px rgba(0,0,0,.3);font-family:Montserrat,sans-serif}
  #login img{height:40px;display:block;margin-bottom:18px}#login h1{font-size:20px;color:#0C2B44;margin:0 0 4px}#login p{color:#6a7886;font-size:13px;margin:0 0 18px}
  #login label{display:block;font-size:11px;font-weight:700;color:#6a7886;text-transform:uppercase;letter-spacing:.05em;margin:12px 0 5px}
  #login input{width:100%;box-sizing:border-box;border:1px solid #dde3ea;border-radius:8px;padding:11px 12px;font-size:14px;font-family:inherit}
  #login button{width:100%;margin-top:18px;border:0;border-radius:8px;padding:12px;background:#F28C28;color:#fff;font-weight:700;font-size:14px;cursor:pointer;font-family:inherit}
  #login .msg{margin-top:12px;font-size:12.5px;color:#c0392b;min-height:16px}#login .ok{color:#1f9d55}`;
  function telaLogin(modo) {
    let el = document.getElementById('login');
    if (!el) { const st = document.createElement('style'); st.textContent = css; document.head.appendChild(st); el = document.createElement('div'); el.id = 'login'; document.body.appendChild(el); }
    if (modo === 'senha') {
      el.innerHTML = `<form class="bx"><img src="assets/logo-colorida.png" alt="Ágil Aduaneira"><h1>Crie sua senha</h1><p>Primeiro acesso: escolha uma senha pessoal com pelo menos 8 caracteres.</p>
      <label>Nova senha</label><input type="password" id="ns1" minlength="8" required autocomplete="new-password"><label>Repita a senha</label><input type="password" id="ns2" minlength="8" required autocomplete="new-password">
      <button type="submit">Salvar senha e entrar</button><div class="msg" id="lmsg"></div></form>`;
      el.querySelector('form').onsubmit = async e => {
        e.preventDefault(); const a = document.getElementById('ns1').value, b = document.getElementById('ns2').value, m = document.getElementById('lmsg');
        if (a.length < 8) { m.textContent = 'A senha precisa ter pelo menos 8 caracteres.'; return; }
        if (a !== b) { m.textContent = 'As senhas não conferem.'; return; }
        const { error } = await sb.auth.updateUser({ password: a, data: { trocar_senha: false } });
        if (error) { m.textContent = 'Não foi possível salvar: ' + error.message; return; }
        const { data } = await sb.auth.getSession(); entrar(data.session, true);
      };
      return;
    }
    el.innerHTML = `<form class="bx"><img src="assets/logo-colorida.png" alt="Ágil Aduaneira"><h1>Ágil Desk</h1><p>CRM &amp; Onboard da Ágil Aduaneira</p>
    <label>E-mail</label><input type="email" id="lem" required autocomplete="username" placeholder="seu.nome@agiladuaneira.com.br">
    <label>Senha</label><input type="password" id="lpw" required autocomplete="current-password">
    <button type="submit">Entrar</button><div class="msg" id="lmsg"></div></form>`;
    el.querySelector('form').onsubmit = async e => {
      e.preventDefault(); const m = document.getElementById('lmsg'); m.className = 'msg'; m.textContent = 'Entrando…';
      const { data, error } = await sb.auth.signInWithPassword({ email: document.getElementById('lem').value.trim(), password: document.getElementById('lpw').value });
      if (error) { m.textContent = /invalid/i.test(error.message) ? 'E-mail ou senha incorretos.' : error.message; return; }
      entrar(data.session);
    };
  }
  let entrou = false;
  async function entrar(session, aposTroca) {
    if (!session) return telaLogin();
    const { data: perm } = await sb.from('usuarios').select('email,nome,papel').ilike('email', session.user.email);
    if (!perm || !perm.length) { await sb.auth.signOut(); telaLogin(); const m = document.getElementById('lmsg'); if (m) m.textContent = 'Este e-mail não tem acesso ao Ágil Desk. Fale com o administrador.'; return; }
    if (!aposTroca && session.user.user_metadata && session.user.user_metadata.trocar_senha) return telaLogin('senha');
    const el = document.getElementById('login'); if (el) el.remove();
    window.AGIL_USUARIO = { email: session.user.email, nome: perm[0].nome };
    const st = document.getElementById('usr');
    if (st) st.innerHTML = `${session.user.email}<br><a href="#" id="sair">Sair</a>`;
    const s = document.getElementById('sair'); if (s) s.onclick = async e => { e.preventDefault(); await sb.auth.signOut(); location.reload(); };
    if (!entrou) { entrou = true; liberar(); }
  }
  sb.auth.getSession().then(({ data }) => data.session ? entrar(data.session) : telaLogin());
})();
