/* 云谷论坛前端：原生 JS 单页应用 */

const state = {
  me: null,
  categories: [],
  stats: null,
  pending: null,
};

const appEl = () => document.getElementById("app");

/* ------------------------------------------------------------ 工具 */

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, char => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[char]);
}

function hue(name) {
  let h = 0;
  for (const char of String(name || "?")) h = (h * 31 + char.charCodeAt(0)) % 360;
  return h;
}

function avatar(user, cls = "") {
  const name = (user && (user.display_name || user.username)) || "?";
  return `<span class="avatar ${cls}" style="--h:${hue(name)}" aria-hidden="true">${esc(name.slice(0, 1))}</span>`;
}

function fmtNum(value) {
  const number = Number(value || 0);
  if (number >= 10000) return `${(number / 10000).toFixed(1).replace(/\.0$/, "")}万`;
  return String(number);
}

function ago(iso) {
  if (!iso) return "";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  const diff = (Date.now() - date.getTime()) / 1000;
  if (diff < 60) return "刚刚";
  if (diff < 3600) return `${Math.floor(diff / 60)} 分钟前`;
  if (diff < 86400) return `${Math.floor(diff / 3600)} 小时前`;
  if (diff < 86400 * 30) return `${Math.floor(diff / 86400)} 天前`;
  return date.toLocaleDateString("zh-CN", { year: "numeric", month: "2-digit", day: "2-digit" });
}

function day(iso) {
  if (!iso) return "";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  return date.toLocaleDateString("zh-CN", { year: "numeric", month: "2-digit", day: "2-digit" });
}

async function api(url, options = {}) {
  const init = { credentials: "same-origin", ...options };
  if (init.body && typeof init.body !== "string") {
    init.body = JSON.stringify(init.body);
    init.headers = { "Content-Type": "application/json", ...(init.headers || {}) };
  }
  const response = await fetch(url, init);
  let data = null;
  try { data = await response.json(); } catch (_) { /* 空响应 */ }
  if (!response.ok) throw new Error((data && data.error) || `请求失败（${response.status}）`);
  return data;
}

let toastTimer = null;
function toast(message) {
  const el = document.getElementById("toast");
  el.textContent = message;
  el.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove("show"), 2400);
}

function loading() {
  appEl().innerHTML = `<div class="page"><div class="loading">加载中…</div></div>`;
}

function errorPage(message) {
  document.title = "出错了 - 云谷论坛";
  return `<div class="page"><div class="panel error-box">
    <strong>出了点问题</strong>
    <p>${esc(message)}</p>
    <a class="btn primary" href="#/">返回首页</a>
  </div></div>`;
}

function emptyBox(title, hint = "") {
  return `<div class="empty"><strong>${esc(title)}</strong>${esc(hint)}</div>`;
}

function pager(data, current, hrefFor) {
  if (!data || data.pages <= 1) return "";
  const pages = data.pages;
  const numbers = [];
  const start = Math.max(1, current - 2);
  const end = Math.min(pages, current + 2);
  if (start > 1) {
    numbers.push(1);
    if (start > 2) numbers.push("…");
  }
  for (let i = start; i <= end; i += 1) numbers.push(i);
  if (end < pages) {
    if (end < pages - 1) numbers.push("…");
    numbers.push(pages);
  }
  return `<nav class="pager" aria-label="分页">${numbers.map(number =>
    number === "…"
      ? `<span class="pager-gap">…</span>`
      : `<a class="${number === current ? "active" : ""}" href="${hrefFor(number)}">${number}</a>`
  ).join("")}</nav>`;
}

function navigate(hash) {
  if (location.hash === hash) route();
  else location.hash = hash;
}

function requireLogin(next) {
  if (state.me) return true;
  state.pending = next || "#/";
  toast("请先登录");
  if (location.hash !== "#/login") location.hash = "#/login";
  else route();
  return false;
}

async function loadMeta() {
  const [categories, stats] = await Promise.all([
    api("/api/categories"), api("/api/stats"),
  ]);
  state.categories = categories.items || [];
  state.stats = stats;
}

/* ------------------------------------------------------------ 顶栏 */

function renderUserNav() {
  const nav = document.getElementById("userNav");
  if (!state.me) {
    nav.innerHTML = `<a class="btn ghost sm" href="#/login">登录</a>
      <a class="btn primary sm" href="#/register">注册</a>`;
    return;
  }
  nav.innerHTML = `<details class="menu">
    <summary>${avatar(state.me)}<span>${esc(state.me.display_name)}</span></summary>
    <div class="menu-pop">
      <a href="#/u/${esc(state.me.id)}">个人主页</a>
      <a href="#/settings">账号设置</a>
      ${state.me.role === "admin" ? '<a href="#/admin">管理后台</a>' : ""}
      <button type="button" data-action="logout">退出登录</button>
    </div>
  </details>`;
}

/* ------------------------------------------------------------ 路由 */

function parseHash() {
  const raw = location.hash.replace(/^#/, "") || "/";
  const [pathPart, queryPart = ""] = raw.split("?");
  const params = {};
  for (const pair of queryPart.split("&")) {
    if (!pair) continue;
    const [key, value = ""] = pair.split("=");
    params[decodeURIComponent(key)] = decodeURIComponent(value);
  }
  return { segments: pathPart.split("/").filter(Boolean), params };
}

async function route() {
  const { segments, params } = parseHash();
  document.querySelectorAll("details.menu[open]").forEach(el => el.removeAttribute("open"));
  loading();
  try {
    const [first, second] = segments;
    if (!first) return await renderHome(params);
    if (first === "c") return await renderCategory(second, params);
    if (first === "p") return await renderThread(second, params);
    if (first === "new") return await renderComposer(null, params);
    if (first === "edit") return await renderComposer(second, params);
    if (first === "login") return renderAuth("login");
    if (first === "register") return renderAuth("register");
    if (first === "u") return await renderProfile(second);
    if (first === "settings") return await renderSettings();
    if (first === "admin") return await renderAdmin();
    renderNotFound();
  } catch (error) {
    appEl().innerHTML = errorPage(error.message);
  }
}

/* ------------------------------------------------------------ 组件 */

function postCard(post) {
  const flags = [
    post.pinned ? '<span class="badge pin">置顶</span>' : "",
    post.locked ? '<span class="badge lock">已锁</span>' : "",
  ].join("");
  return `<article class="post-card">
    <div class="post-main">
      <div class="post-flags">${flags}</div>
      <h2 class="post-title"><a href="#/p/${esc(post.id)}">${esc(post.title)}</a></h2>
      <p class="post-excerpt">${esc(post.excerpt)}</p>
      <div class="post-meta">
        <a class="meta-author" href="#/u/${esc(post.author.id)}">${avatar(post.author, "sm")}<span>${esc(post.author.display_name)}</span></a>
        <a class="chip" href="#/c/${esc(post.category.id)}">${esc(post.category.name)}</a>
        <span>${ago(post.created_at)}</span>
      </div>
    </div>
    <div class="post-side">
      <div class="count"><strong>${fmtNum(post.reply_count)}</strong><span>回复</span></div>
      <div class="count"><strong>${fmtNum(post.views)}</strong><span>浏览</span></div>
    </div>
  </article>`;
}

function asideHtml() {
  const categories = state.categories.map(category => `<a class="cat-row" href="#/c/${esc(category.id)}">
    <span>${esc(category.name)}<small>${esc(category.description || "")}</small></span>
    <em>${category.post_count}</em>
  </a>`).join("");
  const stats = state.stats || {};
  const latest = stats.latest_user;
  return `<aside class="aside">
    <section class="panel pad">
      <div class="aside-head"><h2>版块</h2><a href="#/new">发帖 +</a></div>
      <div class="cat-list">${categories || '<span class="hint">暂无版块</span>'}</div>
    </section>
    <section class="panel pad">
      <h2>社区数据</h2>
      <div class="mini-stats">
        <div class="mini-stat"><strong>${fmtNum(stats.posts || 0)}</strong><span>帖子</span></div>
        <div class="mini-stat"><strong>${fmtNum(stats.replies || 0)}</strong><span>回复</span></div>
        <div class="mini-stat"><strong>${fmtNum(stats.users || 0)}</strong><span>成员</span></div>
        <div class="mini-stat"><strong>${fmtNum(stats.categories || 0)}</strong><span>版块</span></div>
      </div>
      ${latest ? `<div class="latest-user">${avatar(latest, "sm")}<span>新成员 <strong>${esc(latest.display_name)}</strong> · ${ago(latest.created_at)}</span></div>` : ""}
    </section>
    <section class="panel pad tip">
      <h2>社区提示</h2>
      <p>发帖前先选择合适的版块；友善发言、理性讨论。管理员可以置顶、锁帖和管理用户。启动命令：<code>python forum_app/server.py</code></p>
    </section>
  </aside>`;
}

/* ------------------------------------------------------------ 首页 */

async function renderHome(params) {
  const sort = ["latest", "hot", "active"].includes(params.sort) ? params.sort : "latest";
  const keyword = (params.q || "").trim();
  const page = Math.max(1, parseInt(params.page, 10) || 1);
  const query = new URLSearchParams({ sort, page: String(page), size: "10" });
  if (keyword) query.set("q", keyword);
  const data = await api(`/api/posts?${query.toString()}`);

  document.title = keyword ? `搜索：${keyword} - 云谷论坛` : "云谷论坛";
  const searchInput = document.getElementById("searchInput");
  if (searchInput) searchInput.value = keyword;

  const tabHref = target => {
    const sp = new URLSearchParams({ sort: target });
    if (keyword) sp.set("q", keyword);
    return `#/?${sp.toString()}`;
  };
  const pageHref = target => {
    const sp = new URLSearchParams({ sort });
    if (keyword) sp.set("q", keyword);
    sp.set("page", String(target));
    return `#/?${sp.toString()}`;
  };
  const heading = keyword ? `搜索“${esc(keyword)}”` : "社区动态";
  const subtitle = keyword
    ? `共找到 <strong>${data.total}</strong> 条相关帖子 · <a href="#/">清除搜索</a>`
    : "分享想法、提出问题，或看看大家在聊什么。";

  appEl().innerHTML = `<div class="page"><div class="layout">
    <section>
      <div class="feed-head">
        <div>
          <p class="eyebrow">${keyword ? "搜索" : "Community"}</p>
          <h1>${heading}</h1>
          <p class="search-note">${subtitle}</p>
        </div>
        <div class="feed-tools">
          <div class="tabs">
            <a class="tab ${sort === "latest" ? "active" : ""}" href="${tabHref("latest")}">最新</a>
            <a class="tab ${sort === "hot" ? "active" : ""}" href="${tabHref("hot")}">热门</a>
            <a class="tab ${sort === "active" ? "active" : ""}" href="${tabHref("active")}">活跃</a>
          </div>
          <a class="btn primary" href="#/new">发帖</a>
        </div>
      </div>
      <div class="feed">${data.items.map(postCard).join("") ||
        emptyBox("这里还没有帖子", "点击右上角“发帖”，开启第一次讨论。")}</div>
      ${pager(data, page, pageHref)}
    </section>
    ${asideHtml()}
  </div></div>`;
}

/* ------------------------------------------------------------ 版块 */

async function renderCategory(categoryId, params) {
  if (!categoryId) return renderNotFound();
  const page = Math.max(1, parseInt(params.page, 10) || 1);
  const [data, categories] = await Promise.all([
    api(`/api/posts?category=${encodeURIComponent(categoryId)}&page=${page}&size=10`),
    state.categories.length ? Promise.resolve({ items: state.categories }) : api("/api/categories"),
  ]);
  state.categories = categories.items;
  const category = state.categories.find(item => item.id === categoryId);
  if (!category) throw new Error("版块不存在或已被删除");

  document.title = `${category.name} - 云谷论坛`;
  appEl().innerHTML = `<div class="page"><div class="layout">
    <section>
      <div class="feed-head">
        <div>
          <p class="eyebrow">版块</p>
          <h1>${esc(category.name)}</h1>
          <p class="search-note">${esc(category.description || "暂无版块说明")} · ${category.post_count} 个主题</p>
        </div>
        <a class="btn primary" href="#/new?c=${esc(category.id)}">发帖</a>
      </div>
      <div class="feed">${data.items.map(postCard).join("") ||
        emptyBox("这个版块还很安静", "来发第一个帖子吧。")}</div>
      ${pager(data, page, target => `#/c/${esc(category.id)}?page=${target}`)}
    </section>
    ${asideHtml()}
  </div></div>`;
}

/* ------------------------------------------------------------ 帖子详情 */

function likeButton(post) {
  return `<button class="like-btn ${post.liked ? "active" : ""}" data-action="like" data-id="${esc(post.id)}" aria-pressed="${post.liked}">
    <span class="heart">${post.liked ? "♥" : "♡"}</span><span data-like-count>${fmtNum(post.like_count)}</span> 赞
  </button>`;
}

function replyCard(reply, post, page) {
  const canDelete = state.me && (
    state.me.role === "admin"
    || state.me.id === reply.author.id
    || state.me.id === post.author.id
  );
  return `<article class="reply">
    <a href="#/u/${esc(reply.author.id)}">${avatar(reply.author)}</a>
    <div class="reply-body">
      <div class="reply-head">
        <a href="#/u/${esc(reply.author.id)}">${esc(reply.author.display_name)}</a>
        <span class="floor">#${reply.floor}</span>
        <span>${ago(reply.created_at)}</span>
        ${canDelete ? `<button class="btn-link danger" data-action="delete-reply" data-id="${esc(reply.id)}" data-post="${esc(post.id)}" data-page="${page}">删除</button>` : ""}
      </div>
      <div class="reply-content">${esc(reply.content)}</div>
    </div>
  </article>`;
}

function replyBox(post) {
  if (!state.me) {
    return `<div class="login-cta">登录后即可参与讨论 · <a href="#/login">去登录</a> 或 <a href="#/register">注册账号</a></div>`;
  }
  if (post.locked && state.me.role !== "admin") {
    return `<div class="login-cta">本帖已被管理员锁定，暂时无法回复。</div>`;
  }
  return `<form class="panel pad editor" data-form="reply" data-post="${esc(post.id)}">
    <h2 style="font-size:16px;margin-bottom:10px">发表回复</h2>
    <textarea name="content" maxlength="5000" placeholder="友善发言，理性讨论…" required></textarea>
    <div class="form-foot">
      <span class="hint">正在以 ${esc(state.me.display_name)} 的身份回复</span>
      <button class="btn primary" type="submit">发布回复</button>
    </div>
  </form>`;
}

async function renderThread(postId, params) {
  if (!postId) return renderNotFound();
  const page = Math.max(1, parseInt(params.page, 10) || 1);
  const [detail, replies] = await Promise.all([
    api(`/api/posts/${encodeURIComponent(postId)}`),
    api(`/api/posts/${encodeURIComponent(postId)}/replies?page=${page}&size=20`),
  ]);
  const post = detail.post;
  const canEdit = state.me && (state.me.id === post.author.id || state.me.role === "admin");
  const isAdmin = state.me && state.me.role === "admin";
  document.title = `${post.title} - 云谷论坛`;

  const actions = [
    likeButton(post),
    '<span class="spacer"></span>',
    canEdit ? `<a class="btn ghost sm" href="#/edit/${esc(post.id)}">编辑</a>` : "",
    isAdmin ? `<button class="btn ghost sm" data-action="pin-post" data-id="${esc(post.id)}">${post.pinned ? "取消置顶" : "置顶"}</button>` : "",
    isAdmin ? `<button class="btn ghost sm" data-action="lock-post" data-id="${esc(post.id)}">${post.locked ? "解除锁定" : "锁定帖子"}</button>` : "",
    canEdit ? `<button class="btn danger sm" data-action="delete-post" data-id="${esc(post.id)}">删除</button>` : "",
  ].join("");

  appEl().innerHTML = `<div class="page">
    <div class="breadcrumb">
      <a href="#/">首页</a><span>/</span>
      <a href="#/c/${esc(post.category.id)}">${esc(post.category.name)}</a><span>/</span>
      <span>帖子</span>
    </div>
    <div class="layout">
      <section>
        <article class="panel thread">
          <div class="thread-head">
            ${post.pinned || post.locked ? `<div class="post-flags">${post.pinned ? '<span class="badge pin">置顶</span>' : ""}${post.locked ? '<span class="badge lock">已锁</span>' : ""}</div>` : ""}
            <h1>${esc(post.title)}</h1>
            <div class="thread-meta">
              <a class="meta-author" href="#/u/${esc(post.author.id)}">${avatar(post.author, "sm")}<span>${esc(post.author.display_name)}</span></a>
              <a class="chip" href="#/c/${esc(post.category.id)}">${esc(post.category.name)}</a>
              <span>发布于 ${ago(post.created_at)}</span>
              ${post.updated_at && post.updated_at !== post.created_at ? `<span>编辑于 ${ago(post.updated_at)}</span>` : ""}
              <span>${fmtNum(post.views)} 次浏览</span>
            </div>
          </div>
          <div class="thread-body">${esc(post.content)}</div>
          <div class="thread-actions">${actions}</div>
        </article>

        <div class="reply-head-row">
          <h2>全部回复</h2>
          <span>${post.reply_count} 条</span>
        </div>
        <div class="reply-list">${replies.items.map(reply => replyCard(reply, post, page)).join("") ||
          emptyBox("还没有回复", "欢迎留下第一条评论。")}</div>
        ${pager(replies, page, target => `#/p/${esc(post.id)}?page=${target}`)}
        ${replyBox(post)}
      </section>
      ${asideHtml()}
    </div>
  </div>`;
}

/* ------------------------------------------------------------ 发帖 / 编辑 */

async function renderComposer(editId, params) {
  if (!requireLogin(editId ? `#/edit/${editId}` : "#/new")) return;
  let post = null;
  if (editId) {
    post = (await api(`/api/posts/${encodeURIComponent(editId)}?view=0`)).post;
    if (state.me.role !== "admin" && state.me.id !== post.author.id) {
      appEl().innerHTML = errorPage("你没有权限编辑这篇帖子");
      return;
    }
  }
  if (!state.categories.length) await loadMeta();

  const preset = params.c || (post ? post.category.id : "");
  const options = state.categories.map(category =>
    `<option value="${esc(category.id)}" ${category.id === preset ? "selected" : ""}>${esc(category.name)}</option>`
  ).join("");

  document.title = `${editId ? "编辑帖子" : "发布新帖"} - 云谷论坛`;
  appEl().innerHTML = `<div class="page"><div class="narrow">
    <form class="panel composer" data-form="post" ${post ? `data-id="${esc(post.id)}"` : ""}>
      <h1>${editId ? "编辑帖子" : "发布新帖"}</h1>
      <div class="field">
        <label for="post-category">版块</label>
        <select id="post-category" name="category_id" required>${options}</select>
      </div>
      <div class="field">
        <label for="post-title">标题</label>
        <input id="post-title" name="title" maxlength="80" minlength="2" required
          placeholder="用一句话概括你的主题" value="${post ? esc(post.title) : ""}">
        <span class="desc">2-80 个字符</span>
      </div>
      <div class="field">
        <label for="post-content">正文</label>
        <textarea id="post-content" name="content" rows="12" maxlength="20000" required
          placeholder="写下你的想法…支持换行，暂不支持 Markdown。">${post ? esc(post.content) : ""}</textarea>
        <span class="desc">最多 20000 个字符</span>
      </div>
      <div class="form-foot">
        <a class="btn ghost" href="${post ? `#/p/${esc(post.id)}` : "#/"}">取消</a>
        <button class="btn primary" type="submit">${editId ? "保存修改" : "发布帖子"}</button>
      </div>
    </form>
  </div></div>`;
}

/* ------------------------------------------------------------ 登录 / 注册 */

function renderAuth(mode) {
  const isLogin = mode === "login";
  document.title = `${isLogin ? "登录" : "注册"} - 云谷论坛`;
  appEl().innerHTML = `<div class="page"><div class="auth-wrap"><div class="panel auth-card">
    <div class="auth-mark">云</div>
    <h1>${isLogin ? "登录云谷论坛" : "创建新账号"}</h1>
    <p>${isLogin ? "欢迎回来，继续参与讨论。" : "注册后即可发帖、回复和点赞。"}</p>
    <form data-form="${mode}">
      <div class="field">
        <label for="auth-username">用户名</label>
        <input id="auth-username" name="username" autocomplete="username" minlength="3" maxlength="20"
          pattern="[A-Za-z0-9_\\-]{3,20}" placeholder="3-20 位字母、数字、_ 或 -" required>
      </div>
      ${isLogin ? "" : `<div class="field">
        <label for="auth-display">昵称（可选）</label>
        <input id="auth-display" name="display_name" maxlength="24" placeholder="展示在帖子旁的名称">
      </div>`}
      <div class="field">
        <label for="auth-password">密码</label>
        <input id="auth-password" name="password" type="password" minlength="6" maxlength="128"
          autocomplete="${isLogin ? "current-password" : "new-password"}" placeholder="至少 6 位" required>
      </div>
      <button class="btn primary block" type="submit">${isLogin ? "登录" : "注册并登录"}</button>
    </form>
    <div class="auth-switch">
      ${isLogin ? '还没有账号？<a href="#/register">立即注册</a>' : '已经有账号？<a href="#/login">直接登录</a>'}
    </div>
    ${isLogin ? `<div class="demo-note">演示账号：<code>demo</code> / <code>demo123</code><br>管理员账号：<code>admin</code> / <code>admin123</code></div>` : ""}
  </div></div></div>`;
}

/* ------------------------------------------------------------ 个人主页 */

async function renderProfile(userId) {
  if (!userId) return renderNotFound();
  const [profile, posts] = await Promise.all([
    api(`/api/users/${encodeURIComponent(userId)}`),
    api(`/api/posts?author=${encodeURIComponent(userId)}&size=10`),
  ]);
  const user = profile.user;
  const isMe = state.me && state.me.id === user.id;
  document.title = `${user.display_name} 的主页 - 云谷论坛`;

  appEl().innerHTML = `<div class="page"><div class="narrow">
    <section class="panel profile-card">
      <div class="profile-top">
        ${avatar(user, "lg")}
        <div>
          <h1>${esc(user.display_name)} ${user.role === "admin" ? '<span class="badge role">管理员</span>' : ""}</h1>
          <div class="username">@${esc(user.username)} · 加入于 ${day(user.created_at)}</div>
        </div>
        ${isMe ? '<a class="btn ghost" style="margin-left:auto" href="#/settings">编辑资料</a>' : ""}
      </div>
      ${user.bio ? `<p class="profile-bio">${esc(user.bio)}</p>` : '<p class="profile-bio" style="color:var(--muted)">这位用户还没有填写个人简介。</p>'}
      <div class="profile-stats">
        <div><strong>${profile.stats.posts}</strong><span>发布帖子</span></div>
        <div><strong>${profile.stats.replies}</strong><span>发表回复</span></div>
      </div>
    </section>

    <div class="section-title"><h2>最近发布</h2><span class="hint">${posts.total} 个主题</span></div>
    <div class="feed">${posts.items.map(postCard).join("") || emptyBox("还没有发布过帖子")}</div>
  </div></div>`;
}

/* ------------------------------------------------------------ 账号设置 */

async function renderSettings() {
  if (!requireLogin("#/settings")) return;
  const user = state.me;
  document.title = "账号设置 - 云谷论坛";
  appEl().innerHTML = `<div class="page"><div class="narrow">
    <div class="feed-head"><div><p class="eyebrow">Account</p><h1>账号设置</h1></div></div>
    <div class="settings-grid">
      <form class="panel pad settings-card" data-form="profile">
        <h2>个人资料</h2>
        <p>昵称和简介会展示在你的个人主页与帖子旁。</p>
        <div class="field">
          <label for="set-name">昵称</label>
          <input id="set-name" name="display_name" maxlength="24" value="${esc(user.display_name)}" required>
        </div>
        <div class="field">
          <label for="set-bio">个人简介</label>
          <textarea id="set-bio" name="bio" rows="3" maxlength="200" style="min-height:96px"
            placeholder="介绍一下你自己…">${esc(user.bio || "")}</textarea>
        </div>
        <button class="btn primary" type="submit">保存资料</button>
      </form>

      <form class="panel pad settings-card" data-form="password">
        <h2>修改密码</h2>
        <p>修改后当前登录状态保持有效。</p>
        <div class="field"><label for="old-pass">原密码</label><input id="old-pass" name="old_password" type="password" autocomplete="current-password" required></div>
        <div class="form-row">
          <div class="field"><label for="new-pass">新密码</label><input id="new-pass" name="new_password" type="password" minlength="6" maxlength="128" autocomplete="new-password" required></div>
          <div class="field"><label for="confirm-pass">确认新密码</label><input id="confirm-pass" name="confirm" type="password" minlength="6" maxlength="128" autocomplete="new-password" required></div>
        </div>
        <button class="btn primary" type="submit">更新密码</button>
      </form>
    </div>
  </div></div>`;
}

/* ------------------------------------------------------------ 管理后台 */

async function renderAdmin() {
  if (!requireLogin("#/admin")) return;
  if (state.me.role !== "admin") {
    appEl().innerHTML = errorPage("需要管理员权限才能访问该页面");
    return;
  }
  const [users, categories, stats] = await Promise.all([
    api("/api/admin/users"), api("/api/categories"), api("/api/stats"),
  ]);
  state.categories = categories.items;
  state.stats = stats;
  document.title = "管理后台 - 云谷论坛";

  const categoryRows = categories.items.map(category => `<tr>
    <td><strong>${esc(category.name)}</strong><br><small>${esc(category.description || "—")}</small></td>
    <td>${category.post_count}</td>
    <td><button class="btn-link danger" data-action="delete-category" data-id="${esc(category.id)}"
      ${category.post_count > 0 ? "disabled title=\"版块下还有帖子\"" : ""}>删除</button></td>
  </tr>`).join("") || '<tr><td colspan="3">暂无版块</td></tr>';

  const userRows = users.items.map(user => {
    const isSelf = user.id === state.me.id;
    const banned = user.status === "banned";
    return `<tr>
      <td><a class="meta-author" href="#/u/${esc(user.id)}">${avatar(user, "sm")}<span>${esc(user.display_name)}</span></a><br><small>@${esc(user.username)}</small></td>
      <td>${user.role === "admin" ? '<span class="badge role">管理员</span>' : "普通用户"}</td>
      <td>${banned ? '<span class="badge banned">已禁用</span>' : '<span class="badge" style="background:var(--green-soft);color:var(--green)">正常</span>'}</td>
      <td>${user.post_count} / ${user.reply_count}</td>
      <td>${isSelf ? '<span class="hint">当前登录</span>' : `<div class="row-actions">
        <button class="btn-link ${banned ? "" : "danger"}" data-action="${banned ? "unban" : "ban"}" data-id="${esc(user.id)}">${banned ? "恢复" : "禁用"}</button>
        <button class="btn-link" data-action="${user.role === "admin" ? "demote" : "promote"}" data-id="${esc(user.id)}">${user.role === "admin" ? "取消管理员" : "设为管理员"}</button>
      </div>`}</td>
    </tr>`;
  }).join("");

  appEl().innerHTML = `<div class="page">
    <div class="feed-head"><div><p class="eyebrow">Admin</p><h1>管理后台</h1></div><a class="btn ghost" href="#/">返回论坛</a></div>
    <div class="admin-stats">
      <div class="admin-stat"><span>成员</span><strong>${stats.users}</strong></div>
      <div class="admin-stat"><span>帖子</span><strong>${stats.posts}</strong></div>
      <div class="admin-stat"><span>回复</span><strong>${stats.replies}</strong></div>
      <div class="admin-stat"><span>版块</span><strong>${stats.categories}</strong></div>
    </div>

    <form class="panel pad" data-form="category" style="margin-bottom:16px">
      <h2>新建版块</h2>
      <div class="form-row" style="margin-top:12px">
        <div class="field"><label for="cat-name">版块名称</label><input id="cat-name" name="name" minlength="2" maxlength="20" required placeholder="例如：前端开发"></div>
        <div class="field"><label for="cat-desc">版块说明</label><input id="cat-desc" name="description" maxlength="100" placeholder="一句话介绍这个版块"></div>
      </div>
      <button class="btn primary" type="submit">添加版块</button>
    </form>

    <section class="panel" style="margin-bottom:16px">
      <div class="pad" style="padding-bottom:0"><h2>版块管理</h2></div>
      <div class="table-wrap"><table>
        <thead><tr><th>版块</th><th>帖子数</th><th>操作</th></tr></thead>
        <tbody>${categoryRows}</tbody>
      </table></div>
    </section>

    <section class="panel">
      <div class="pad" style="padding-bottom:0"><h2>用户管理</h2></div>
      <div class="table-wrap"><table>
        <thead><tr><th>用户</th><th>角色</th><th>状态</th><th>帖子 / 回复</th><th>操作</th></tr></thead>
        <tbody>${userRows}</tbody>
      </table></div>
    </section>
  </div>`;
}

/* ------------------------------------------------------------ 404 */

function renderNotFound() {
  document.title = "页面不存在 - 云谷论坛";
  appEl().innerHTML = `<div class="page"><div class="panel error-box not-found">
    <h1>404</h1>
    <strong>没有找到这个页面</strong>
    <p>链接可能已经失效，或者内容已被删除。</p>
    <a class="btn primary" href="#/">返回首页</a>
  </div></div>`;
}

/* ------------------------------------------------------------ 事件 */

document.getElementById("searchForm").addEventListener("submit", event => {
  event.preventDefault();
  const keyword = document.getElementById("searchInput").value.trim();
  location.hash = keyword ? `#/?q=${encodeURIComponent(keyword)}` : "#/";
});

document.addEventListener("click", async event => {
  if (!event.target.closest("details.menu")) {
    document.querySelectorAll("details.menu[open]").forEach(el => el.removeAttribute("open"));
  }

  const trigger = event.target.closest("[data-action]");
  if (!trigger) return;
  const action = trigger.dataset.action;
  const id = trigger.dataset.id || "";
  if (trigger.disabled) return;

  try {
    if (action === "logout") {
      await api("/api/logout", { method: "POST" });
      state.me = null;
      renderUserNav();
      toast("已退出登录");
      navigate("#/");
      return;
    }

    if (action === "like") {
      if (!requireLogin(location.hash || "#/")) return;
      const result = await api(`/api/posts/${encodeURIComponent(id)}/like`, { method: "POST" });
      trigger.classList.toggle("active", result.liked);
      trigger.setAttribute("aria-pressed", String(result.liked));
      const heart = trigger.querySelector(".heart");
      const count = trigger.querySelector("[data-like-count]");
      if (heart) heart.textContent = result.liked ? "♥" : "♡";
      if (count) count.textContent = fmtNum(result.like_count);
      return;
    }

    if (action === "pin-post" || action === "lock-post") {
      const endpoint = action === "pin-post" ? "pin" : "lock";
      await api(`/api/posts/${encodeURIComponent(id)}/${endpoint}`, { method: "POST" });
      toast(action === "pin-post" ? "置顶状态已更新" : "锁帖状态已更新");
      await route();
      return;
    }

    if (action === "delete-post") {
      if (!confirm("确认删除这篇帖子？回复和点赞也会一并删除。")) return;
      await api(`/api/posts/${encodeURIComponent(id)}`, { method: "DELETE" });
      toast("帖子已删除");
      navigate("#/");
      return;
    }

    if (action === "delete-reply") {
      if (!confirm("确认删除这条回复？")) return;
      await api(`/api/replies/${encodeURIComponent(id)}`, { method: "DELETE" });
      toast("回复已删除");
      await route();
      return;
    }

    if (action === "delete-category") {
      if (!confirm("确认删除这个版块？")) return;
      await api(`/api/categories/${encodeURIComponent(id)}`, { method: "DELETE" });
      toast("版块已删除");
      await loadMeta();
      await route();
      return;
    }

    if (action === "ban" || action === "unban") {
      if (action === "ban" && !confirm("禁用后该用户将无法登录，确认继续？")) return;
      await api(`/api/admin/users/${encodeURIComponent(id)}/status`, {
        method: "POST", body: { status: action === "ban" ? "banned" : "active" },
      });
      toast(action === "ban" ? "用户已禁用" : "用户已恢复");
      await route();
      return;
    }

    if (action === "promote" || action === "demote") {
      await api(`/api/admin/users/${encodeURIComponent(id)}/role`, {
        method: "POST", body: { role: action === "promote" ? "admin" : "user" },
      });
      toast(action === "promote" ? "已设为管理员" : "已取消管理员");
      await route();
    }
  } catch (error) {
    toast(error.message);
  }
});

document.addEventListener("submit", async event => {
  const form = event.target.closest("form[data-form]");
  if (!form) return;
  event.preventDefault();

  const kind = form.dataset.form;
  const body = Object.fromEntries(new FormData(form));
  const submit = form.querySelector('button[type="submit"]');
  if (submit) submit.disabled = true;

  try {
    if (kind === "login" || kind === "register") {
      const result = await api(`/api/${kind}`, { method: "POST", body });
      state.me = result.user;
      await loadMeta();
      renderUserNav();
      const next = state.pending || "#/";
      state.pending = null;
      toast(kind === "login" ? `欢迎回来，${result.user.display_name}` : "注册成功，欢迎加入");
      navigate(next);
      return;
    }

    if (kind === "post") {
      const editId = form.dataset.id;
      if (editId) {
        await api(`/api/posts/${encodeURIComponent(editId)}`, {
          method: "PUT",
          body: { title: body.title, content: body.content, category_id: body.category_id },
        });
        toast("帖子已更新");
        navigate(`#/p/${encodeURIComponent(editId)}`);
      } else {
        const result = await api("/api/posts", {
          method: "POST",
          body: { title: body.title, content: body.content, category_id: body.category_id },
        });
        await loadMeta();
        toast("发布成功");
        navigate(`#/p/${result.post.id}`);
      }
      return;
    }

    if (kind === "reply") {
      const postId = form.dataset.post;
      const result = await api(`/api/posts/${encodeURIComponent(postId)}/replies`, {
        method: "POST", body: { content: body.content },
      });
      toast("回复成功");
      const page = Math.max(1, Math.ceil((result.reply.floor || 1) / 20));
      navigate(`#/p/${encodeURIComponent(postId)}?page=${page}`);
      return;
    }

    if (kind === "profile") {
      const result = await api("/api/me", {
        method: "PUT",
        body: { display_name: body.display_name, bio: body.bio || "" },
      });
      state.me = result.user;
      renderUserNav();
      toast("资料已保存");
      await route();
      return;
    }

    if (kind === "password") {
      if (body.new_password !== body.confirm) throw new Error("两次输入的新密码不一致");
      await api("/api/me/password", {
        method: "POST",
        body: { old_password: body.old_password, new_password: body.new_password },
      });
      form.reset();
      toast("密码已更新");
      return;
    }

    if (kind === "category") {
      await api("/api/categories", {
        method: "POST",
        body: { name: body.name, description: body.description || "" },
      });
      toast("版块已创建");
      await loadMeta();
      await route();
    }
  } catch (error) {
    toast(error.message);
    if (submit) submit.disabled = false;
  }
});

/* ------------------------------------------------------------ 启动 */

window.addEventListener("hashchange", route);

async function boot() {
  renderUserNav();
  try {
    const [me, categories, stats] = await Promise.all([
      api("/api/me"), api("/api/categories"), api("/api/stats"),
    ]);
    state.me = me.user;
    state.categories = categories.items;
    state.stats = stats;
  } catch (error) {
    toast(error.message);
  }
  renderUserNav();
  await route();
}

boot();
