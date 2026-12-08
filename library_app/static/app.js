const state = { books: [], members: [], loans: [] };

async function api(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "请求失败");
  return data;
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, char => ({ "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;" })[char]);
}

function toast(message) {
  const element = document.getElementById("toast");
  element.textContent = message;
  element.classList.add("show");
  setTimeout(() => element.classList.remove("show"), 2200);
}

function table(headers, rows) {
  return `<table><thead><tr>${headers.map(item => `<th>${escapeHtml(item)}</th>`).join("")}</tr></thead><tbody>${rows.join("") || '<tr><td colspan="99">暂无数据</td></tr>'}</tbody></table>`;
}

function statusLabel(value) {
  const unavailable = value === "unavailable";
  return `<span class="status${unavailable ? " unavailable" : ""}">${escapeHtml(value)}</span>`;
}

async function loadData() {
  const [books, members, loans] = await Promise.all([
    api("/api/books"), api("/api/members"), api("/api/loans"),
  ]);
  state.books = books.items;
  state.members = members.items;
  state.loans = loans.items;
  renderAll();
}

function renderAll() {
  document.getElementById("stats").innerHTML = `
    <div class="stat"><span>馆藏图书</span><strong>${state.books.length}</strong></div>
    <div class="stat"><span>图书册数</span><strong>${state.books.reduce((sum, item) => sum + Number(item.total_copies || 0), 0)}</strong></div>
    <div class="stat"><span>注册读者</span><strong>${state.members.length}</strong></div>
    <div class="stat"><span>当前借阅</span><strong>${state.loans.filter(item => item.status === "borrowed").length}</strong></div>`;

  renderBooks(state.books);
  renderMembers();
  renderLoans();

  const bookRows = state.books.slice(0, 6).map(item => `<tr><td>${escapeHtml(item.title)}</td><td>${escapeHtml(item.author_name)}</td><td>${escapeHtml(item.available_copies)}</td></tr>`);
  document.getElementById("recentBooks").innerHTML = table(["书名", "作者", "可借"], bookRows);

  const loanRows = state.loans.slice(0, 6).map(item => `<tr><td>${escapeHtml(item.loan_no)}</td><td>${statusLabel(item.status)}</td></tr>`);
  document.getElementById("recentLoans").innerHTML = table(["借阅号", "状态"], loanRows);
}

function renderBooks(items) {
  const rows = items.map(item => `<tr>
    <td><strong>${escapeHtml(item.title)}</strong><br><small>${escapeHtml(item.isbn)}</small></td>
    <td>${escapeHtml(item.author_name)}</td><td>${escapeHtml(item.category_name)}</td>
    <td>${escapeHtml(item.available_copies)} / ${escapeHtml(item.total_copies)}</td>
    <td>${statusLabel(item.status)}</td>
    <td><button class="action" data-delete-book="${escapeHtml(item._id)}">删除</button></td>
  </tr>`);
  document.getElementById("bookTable").innerHTML = table(["图书", "作者", "分类", "库存", "状态", "操作"], rows);
}

function renderMembers(items = state.members) {
  const rows = items.map(item => `<tr><td>${escapeHtml(item.member_no)}</td><td><strong>${escapeHtml(item.name)}</strong></td><td>${escapeHtml(item.phone)}</td><td>${escapeHtml(item.email)}</td><td>${statusLabel(item.status)}</td><td><button class="action" data-delete-member="${escapeHtml(item._id)}">删除</button></td></tr>`);
  document.getElementById("memberTable").innerHTML = table(["编号", "姓名", "手机", "邮箱", "状态", "操作"], rows);
}

function renderLoans() {
  const rows = state.loans.map(item => `<tr><td>${escapeHtml(item.loan_no)}</td><td>${escapeHtml(item.member_id)}</td><td>${escapeHtml(item.book_id)}</td><td>${escapeHtml(item.loan_date)}</td><td>${escapeHtml(item.due_date)}</td><td>${statusLabel(item.status)}</td><td>${item.status === "borrowed" ? `<button class="action return" data-return-loan="${escapeHtml(item._id)}">归还</button>` : "—"}</td></tr>`);
  document.getElementById("loanTable").innerHTML = table(["借阅号", "读者", "图书", "借出", "应还", "状态", "操作"], rows);
}

document.querySelectorAll(".nav-item").forEach(button => {
  button.addEventListener("click", () => {
    document.querySelectorAll(".nav-item").forEach(item => item.classList.remove("active"));
    document.querySelectorAll(".page").forEach(page => page.classList.remove("active"));
    button.classList.add("active");
    document.getElementById(button.dataset.page).classList.add("active");
    document.getElementById("pageTitle").textContent = button.textContent;
  });
});

["openBookDialog", "openBookDialog2"].forEach(id => {
  document.getElementById(id).addEventListener("click", () => document.getElementById("bookDialog").showModal());
});
document.getElementById("openMemberDialog").addEventListener("click", () => document.getElementById("memberDialog").showModal());
document.getElementById("openLoanDialog").addEventListener("click", async () => {
  await loadData();
  document.getElementById("loanMember").innerHTML = state.members.map(item => `<option value="${escapeHtml(item._id)}">${escapeHtml(item.name)} (${escapeHtml(item.member_no)})</option>`).join("");
  document.getElementById("loanBook").innerHTML = state.books.filter(item => item.available_copies > 0).map(item => `<option value="${escapeHtml(item._id)}">${escapeHtml(item.title)}</option>`).join("");
  document.getElementById("loanDialog").showModal();
});

document.querySelectorAll("[data-close]").forEach(button => button.addEventListener("click", () => document.getElementById(button.dataset.close).close()));

document.getElementById("bookForm").addEventListener("submit", async event => {
  event.preventDefault();
  const body = Object.fromEntries(new FormData(event.currentTarget));
  try {
    await api("/api/books", { method: "POST", body: JSON.stringify(body) });
    event.currentTarget.reset();
    document.getElementById("bookDialog").close();
    toast("图书添加成功");
    await loadData();
  } catch (error) { toast(error.message); }
});

document.getElementById("memberForm").addEventListener("submit", async event => {
  event.preventDefault();
  const body = Object.fromEntries(new FormData(event.currentTarget));
  try {
    await api("/api/members", { method: "POST", body: JSON.stringify(body) });
    event.currentTarget.reset();
    document.getElementById("memberDialog").close();
    toast("读者添加成功");
    await loadData();
  } catch (error) { toast(error.message); }
});

document.getElementById("loanForm").addEventListener("submit", async event => {
  event.preventDefault();
  const body = Object.fromEntries(new FormData(event.currentTarget));
  try {
    await api("/api/loans", { method: "POST", body: JSON.stringify(body) });
    document.getElementById("loanDialog").close();
    toast("借阅办理成功");
    await loadData();
  } catch (error) { toast(error.message); }
});

document.getElementById("bookSearch").addEventListener("input", event => {
  const keyword = event.target.value.trim().toLowerCase();
  renderBooks(state.books.filter(item => `${item.title} ${item.isbn} ${item.author_name}`.toLowerCase().includes(keyword)));
});

document.getElementById("memberSearch").addEventListener("input", event => {
  const keyword = event.target.value.trim().toLowerCase();
  renderMembers(state.members.filter(item =>
    `${item.member_no} ${item.name} ${item.phone} ${item.email}`
      .toLowerCase()
      .includes(keyword)
  ));
});

document.addEventListener("click", async event => {
  const deleteButton = event.target.closest("[data-delete-book]");
  if (deleteButton && confirm("确认删除这本图书？")) {
    try { await api(`/api/books/${deleteButton.dataset.deleteBook}`, { method: "DELETE" }); toast("图书已删除"); await loadData(); } catch (error) { toast(error.message); }
  }

  const returnButton = event.target.closest("[data-return-loan]");
  if (returnButton) {
    try { await api(`/api/loans/${returnButton.dataset.returnLoan}/return`, { method: "POST", body: "{}" }); toast("图书已归还"); await loadData(); } catch (error) { toast(error.message); }
  }

  const memberDeleteButton = event.target.closest("[data-delete-member]");
  if (memberDeleteButton && confirm("确认删除这位读者？")) {
    try { await api(`/api/members/${memberDeleteButton.dataset.deleteMember}`, { method: "DELETE" }); toast("读者已删除"); await loadData(); } catch (error) { toast(error.message); }
  }
});

const loginScreen = document.getElementById("loginScreen");
const loginForm = document.getElementById("loginForm");

if (sessionStorage.getItem("library_authenticated") === "true") {
  loginScreen.classList.add("hidden");
}

loginForm.addEventListener("submit", async event => {
  event.preventDefault();
  const body = Object.fromEntries(new FormData(event.currentTarget));

  try {
    await api("/api/login", { method: "POST", body: JSON.stringify(body) });
    sessionStorage.setItem("library_authenticated", "true");
    loginScreen.classList.add("hidden");
    toast("登录成功");
    await loadData();
  } catch (error) {
    toast(error.message);
  }
});

if (sessionStorage.getItem("library_authenticated") === "true") {
  loadData().catch(error => toast(error.message));
}
