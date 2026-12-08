"""JSONLite 数据库管理工具（Tkinter）。

启动：
    python db_manager/app.py
    python db_manager/app.py path/to/database
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, simpledialog, ttk
from tkinter.scrolledtext import ScrolledText

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db_manager.core import (  # noqa: E402
    DatabaseTool,
    cell_text,
    format_bytes,
    json_text,
    parse_query,
    split_columns,
    valid_table_name,
)

APP_TITLE = "JSONLite 数据库管理工具"
DEFAULT_DB = ROOT / "database" / "forum"
PAGE_SIZES = ("20", "50", "100", "200")
NO_SORT = "（默认顺序）"

UI_FONT = ("Microsoft YaHei UI", 9)
MONO_FONT = ("Consolas", 10)


class DbManagerApp(tk.Tk):
    def __init__(self, db_path: str | Path | None = None) -> None:
        super().__init__()
        self.manager: DatabaseTool | None = None
        self.current_table: str | None = None
        self.schema: dict | None = None
        self.records: list[dict] = []
        self.total = 0
        self.offset = 0
        self._loading_table = False

        self.title(APP_TITLE)
        self._set_initial_geometry()
        self.minsize(960, 600)
        self._setup_style()
        self._build_vars()
        self._build_menu()
        self._build_toolbar()
        self._build_body()
        self._build_status()
        self._bind_shortcuts()
        self.protocol("WM_DELETE_WINDOW", self.on_close)

        initial = Path(db_path) if db_path else (DEFAULT_DB if DEFAULT_DB.is_dir() else None)
        if initial is not None:
            self.after(60, lambda: self.open_database(initial))
        else:
            self.after(60, self._show_welcome)

    # ------------------------------------------------------------ 初始化

    def _set_initial_geometry(self) -> None:
        screen_w = self.winfo_screenwidth()
        screen_h = self.winfo_screenheight()
        # 预留标题栏/边框空间，确保 1280x720 这类小屏也能完整显示。
        width = min(1280, max(960, screen_w - 100))
        height = min(800, max(600, screen_h - 140))
        left = max(0, (screen_w - width) // 2)
        top = max(0, (screen_h - height) // 2)
        self.geometry(f"{width}x{height}+{left}+{top}")

    def _setup_style(self) -> None:
        self.option_add("*Font", UI_FONT)
        style = ttk.Style(self)
        for theme in ("vista", "clam", "default"):
            if theme in style.theme_names():
                try:
                    style.theme_use(theme)
                    break
                except tk.TclError:
                    continue
        style.configure("Toolbar.TButton", padding=(9, 4))
        style.configure("Treeview", rowheight=25, font=UI_FONT)
        style.configure("Treeview.Heading", font=("Microsoft YaHei UI", 9, "bold"))
        style.configure("Title.TLabel", font=("Microsoft YaHei UI", 10, "bold"))
        style.configure("Muted.TLabel", foreground="#667085")
        style.configure("Warn.TLabel", foreground="#b54708")
        style.configure("Status.TLabel", padding=(8, 3))

    def _build_vars(self) -> None:
        self.db_path_var = tk.StringVar(value="未打开数据库")
        self.status_var = tk.StringVar(value="就绪")
        self.query_var = tk.StringVar()
        self.sort_var = tk.StringVar(value=NO_SORT)
        self.reverse_var = tk.BooleanVar(value=False)
        self.page_size_var = tk.StringVar(value="50")
        self.page_info_var = tk.StringVar(value="—")

    def _build_menu(self) -> None:
        menubar = tk.Menu(self)

        file_menu = tk.Menu(menubar, tearoff=False)
        file_menu.add_command(label="打开数据库...", accelerator="Ctrl+O", command=self.choose_database)
        file_menu.add_command(label="重新加载", accelerator="F5", command=self.reload_database)
        file_menu.add_command(label="打开数据目录", command=self.open_data_dir)
        file_menu.add_separator()
        file_menu.add_command(label="导出当前表...", command=self.export_table)
        file_menu.add_command(label="从 JSON 导入当前表...", command=self.import_table)
        file_menu.add_separator()
        file_menu.add_command(label="退出", command=self.on_close)
        menubar.add_cascade(label="文件", menu=file_menu)

        record_menu = tk.Menu(menubar, tearoff=False)
        record_menu.add_command(label="新增记录", accelerator="Ctrl+N", command=self.new_record)
        record_menu.add_command(label="编辑记录", accelerator="Ctrl+E", command=self.edit_record)
        record_menu.add_command(label="删除所选记录", accelerator="Delete", command=self.delete_records)
        record_menu.add_separator()
        record_menu.add_command(label="复制记录 JSON", command=self.copy_record_json)
        record_menu.add_command(label="复制 _id", command=self.copy_record_id)
        menubar.add_cascade(label="记录", menu=record_menu)

        table_menu = tk.Menu(menubar, tearoff=False)
        table_menu.add_command(label="新建表...", command=self.new_table)
        table_menu.add_command(label="添加列...", command=self.add_column)
        table_menu.add_command(label="创建索引...", command=self.create_index)
        table_menu.add_command(label="设置唯一列...", command=self.set_unique_columns)
        table_menu.add_separator()
        table_menu.add_command(label="删除当前表...", command=self.drop_table)
        menubar.add_cascade(label="表", menu=table_menu)

        tools_menu = tk.Menu(menubar, tearoff=False)
        tools_menu.add_command(label="迁移长字段为 blob...", command=self.migrate_blobs)
        tools_menu.add_command(label="回收无引用 blob...", command=self.gc_blobs)
        tools_menu.add_separator()
        tools_menu.add_command(label="数据库统计...", command=self.show_stats)
        menubar.add_cascade(label="工具", menu=tools_menu)

        help_menu = tk.Menu(menubar, tearoff=False)
        help_menu.add_command(label="使用说明", command=self.show_help)
        help_menu.add_command(label="关于", command=self.show_about)
        menubar.add_cascade(label="帮助", menu=help_menu)

        self.configure(menu=menubar)

    def _build_toolbar(self) -> None:
        bar = ttk.Frame(self, padding=(8, 7, 8, 4))
        bar.pack(fill=tk.X)

        ttk.Button(
            bar,
            text="打开数据库",
            style="Toolbar.TButton",
            command=self.choose_database,
        ).pack(side=tk.LEFT)
        ttk.Button(bar, text="刷新", style="Toolbar.TButton", command=self.reload_database).pack(
            side=tk.LEFT, padx=(6, 0)
        )
        ttk.Separator(bar, orient=tk.VERTICAL).pack(side=tk.LEFT, fill=tk.Y, padx=10)
        self.btn_new = ttk.Button(bar, text="新增记录", style="Toolbar.TButton", command=self.new_record)
        self.btn_new.pack(side=tk.LEFT)
        self.btn_edit = ttk.Button(bar, text="编辑", style="Toolbar.TButton", command=self.edit_record)
        self.btn_edit.pack(side=tk.LEFT, padx=(6, 0))
        self.btn_delete = ttk.Button(bar, text="删除", style="Toolbar.TButton", command=self.delete_records)
        self.btn_delete.pack(side=tk.LEFT, padx=(6, 0))
        self.btn_export = ttk.Button(bar, text="导出", style="Toolbar.TButton", command=self.export_table)
        self.btn_export.pack(side=tk.LEFT, padx=(6, 0))
        self.path_label = ttk.Label(bar, textvariable=self.db_path_var, style="Muted.TLabel", anchor="e")
        self.path_label.pack(side=tk.RIGHT, fill=tk.X, expand=True, padx=(16, 0))

    def _build_body(self) -> None:
        paned = ttk.PanedWindow(self, orient=tk.HORIZONTAL)
        paned.pack(fill=tk.BOTH, expand=True, padx=8, pady=(0, 4))

        left = ttk.Frame(paned, width=280)
        paned.add(left, weight=0)
        right = ttk.Frame(paned)
        paned.add(right, weight=1)

        # 左侧：表清单
        head = ttk.Frame(left)
        head.pack(fill=tk.X, pady=(0, 5))
        ttk.Label(head, text="数据表", style="Title.TLabel").pack(side=tk.LEFT)
        self.table_count_label = ttk.Label(head, text="", style="Muted.TLabel")
        self.table_count_label.pack(side=tk.RIGHT)

        table_box = ttk.Frame(left)
        self.table_tree = ttk.Treeview(
            table_box,
            columns=("name", "count", "columns"),
            show="headings",
            selectmode="browse",
        )
        self.table_tree.heading("name", text="表名")
        self.table_tree.heading("count", text="记录")
        self.table_tree.heading("columns", text="列")
        self.table_tree.column("name", width=150, minwidth=90, anchor="w")
        self.table_tree.column("count", width=60, minwidth=45, anchor="e")
        self.table_tree.column("columns", width=50, minwidth=40, anchor="e")
        table_scroll = ttk.Scrollbar(table_box, orient=tk.VERTICAL, command=self.table_tree.yview)
        self.table_tree.configure(yscrollcommand=table_scroll.set)
        self.table_tree.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        table_scroll.pack(side=tk.RIGHT, fill=tk.Y)
        self.table_tree.bind("<<TreeviewSelect>>", self._on_table_select)

        table_actions = ttk.Frame(left)
        self.btn_new_table = ttk.Button(table_actions, text="新建表", command=self.new_table)
        self.btn_new_table.pack(side=tk.LEFT)
        ttk.Button(
            table_actions,
            text="刷新表",
            command=lambda: self.refresh_tables(select=self.current_table),
        ).pack(side=tk.LEFT, padx=(6, 0))

        tip = ttk.Label(
            left,
            text="双击记录可编辑；Ctrl+N 新增，F5 刷新",
            style="Muted.TLabel",
            wraplength=255,
        )
        # 先把底部小工具条占好位置，再让表格吃掉剩余空间，避免被挤出窗口。
        tip.pack(side=tk.BOTTOM, fill=tk.X, pady=(6, 0))
        table_actions.pack(side=tk.BOTTOM, fill=tk.X, pady=(6, 0))
        table_box.pack(side=tk.TOP, fill=tk.BOTH, expand=True)

        # 右侧：数据 / 结构
        self.notebook = ttk.Notebook(right)
        self.notebook.pack(fill=tk.BOTH, expand=True)
        self.data_tab = ttk.Frame(self.notebook, padding=(0, 6, 0, 0))
        self.structure_tab = ttk.Frame(self.notebook, padding=(0, 6, 0, 0))
        self.notebook.add(self.data_tab, text="  数据  ")
        self.notebook.add(self.structure_tab, text="  表结构  ")

        self._build_data_tab()
        self._build_structure_tab()
        self._update_action_states()

    def _build_data_tab(self) -> None:
        filter_bar = ttk.Frame(self.data_tab)
        filter_bar.pack(fill=tk.X, pady=(0, 5))

        ttk.Label(filter_bar, text="查询条件").pack(side=tk.LEFT)
        self.query_entry = ttk.Entry(filter_bar, textvariable=self.query_var)
        self.query_entry.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(6, 6))
        self.query_entry.bind("<Return>", lambda _event: self.apply_filter())
        ttk.Button(filter_bar, text="查询", width=7, command=self.apply_filter).pack(side=tk.LEFT)
        ttk.Button(filter_bar, text="清空", width=7, command=self.clear_filter).pack(
            side=tk.LEFT, padx=(5, 0)
        )

        option_bar = ttk.Frame(self.data_tab)
        option_bar.pack(fill=tk.X, pady=(0, 6))
        ttk.Label(option_bar, text="排序").pack(side=tk.LEFT)
        self.sort_combo = ttk.Combobox(
            option_bar,
            textvariable=self.sort_var,
            state="readonly",
            width=18,
            values=(NO_SORT,),
        )
        self.sort_combo.pack(side=tk.LEFT, padx=(6, 14))
        self.sort_combo.bind(
            "<<ComboboxSelected>>",
            lambda _event: self.refresh_records(reset_offset=True),
        )
        ttk.Checkbutton(
            option_bar,
            text="倒序",
            variable=self.reverse_var,
            command=lambda: self.refresh_records(reset_offset=True),
        ).pack(side=tk.LEFT, padx=(0, 16))
        ttk.Label(option_bar, text="每页").pack(side=tk.LEFT)
        size_combo = ttk.Combobox(
            option_bar,
            textvariable=self.page_size_var,
            state="readonly",
            width=6,
            values=PAGE_SIZES,
        )
        size_combo.pack(side=tk.LEFT, padx=(6, 16))
        size_combo.bind(
            "<<ComboboxSelected>>",
            lambda _event: self.refresh_records(reset_offset=True),
        )
        self.btn_prev = ttk.Button(option_bar, text="上一页", width=8, command=self.prev_page)
        self.btn_prev.pack(side=tk.LEFT)
        ttk.Label(
            option_bar,
            textvariable=self.page_info_var,
            style="Muted.TLabel",
            width=28,
            anchor="center",
        ).pack(side=tk.LEFT, padx=8)
        self.btn_next = ttk.Button(option_bar, text="下一页", width=8, command=self.next_page)
        self.btn_next.pack(side=tk.LEFT)
        ttk.Label(option_bar, text='例：{"status": "active"}', style="Muted.TLabel").pack(side=tk.RIGHT)

        tree_box = ttk.Frame(self.data_tab)
        self.record_tree = ttk.Treeview(tree_box, show="headings", selectmode="extended")
        y_scroll = ttk.Scrollbar(tree_box, orient=tk.VERTICAL, command=self.record_tree.yview)
        x_scroll = ttk.Scrollbar(self.data_tab, orient=tk.HORIZONTAL, command=self.record_tree.xview)
        self.record_tree.configure(yscrollcommand=y_scroll.set, xscrollcommand=x_scroll.set)
        self.record_tree.pack(in_=tree_box, side=tk.LEFT, fill=tk.BOTH, expand=True)
        y_scroll.pack(in_=tree_box, side=tk.RIGHT, fill=tk.Y)
        self.record_tree.bind("<Double-1>", self._on_record_double_click)
        self.record_tree.bind("<Button-3>", self._on_record_context)
        self.record_tree.bind("<Delete>", lambda _event: self.delete_records())
        self.record_tree.bind("<<TreeviewSelect>>", lambda _event: self._update_action_states())
        self.record_tree.tag_configure("odd", background="#f5f7fa")
        self._build_context_menu()

        self.empty_hint = ttk.Label(
            self.data_tab,
            text="选择左侧数据表后，这里会显示记录；双击一行即可编辑完整 JSON。",
            style="Muted.TLabel",
        )
        # 先占住底部提示和横向滚动条，再让表格扩展，避免它们被挤出窗口。
        self.empty_hint.pack(side=tk.BOTTOM, fill=tk.X, pady=(5, 0))
        x_scroll.pack(side=tk.BOTTOM, fill=tk.X)
        tree_box.pack(side=tk.TOP, fill=tk.BOTH, expand=True)

    def _build_context_menu(self) -> None:
        self.context_menu = tk.Menu(self, tearoff=False)
        self.context_menu.add_command(label="编辑记录", command=self.edit_record)
        self.context_menu.add_command(label="复制记录 JSON", command=self.copy_record_json)
        self.context_menu.add_command(label="复制 _id", command=self.copy_record_id)
        self.context_menu.add_separator()
        self.context_menu.add_command(label="删除记录", command=self.delete_records)

    def _build_structure_tab(self) -> None:
        info_box = ttk.Frame(self.structure_tab)
        self.schema_text = tk.Text(
            info_box,
            wrap="none",
            font=MONO_FONT,
            background="#fbfcfd",
            relief="flat",
            borderwidth=1,
            padx=10,
            pady=8,
        )
        y_scroll = ttk.Scrollbar(info_box, orient=tk.VERTICAL, command=self.schema_text.yview)
        x_scroll = ttk.Scrollbar(self.structure_tab, orient=tk.HORIZONTAL, command=self.schema_text.xview)
        self.schema_text.configure(
            yscrollcommand=y_scroll.set, xscrollcommand=x_scroll.set, state=tk.DISABLED
        )
        self.schema_text.pack(in_=info_box, side=tk.LEFT, fill=tk.BOTH, expand=True)
        y_scroll.pack(in_=info_box, side=tk.RIGHT, fill=tk.Y)

        buttons = ttk.Frame(self.structure_tab)
        for text, command in (
            ("添加列", self.add_column),
            ("创建索引", self.create_index),
            ("设置唯一列", self.set_unique_columns),
            ("迁移 blob", self.migrate_blobs),
            ("回收 blob", self.gc_blobs),
            ("删除表", self.drop_table),
        ):
            ttk.Button(buttons, text=text, command=command).pack(side=tk.LEFT, padx=(0, 6))
        # 底部按钮和滚动条先占位，文本区再扩展。
        buttons.pack(side=tk.BOTTOM, fill=tk.X, pady=(7, 0))
        x_scroll.pack(side=tk.BOTTOM, fill=tk.X)
        info_box.pack(side=tk.TOP, fill=tk.BOTH, expand=True)

    def _build_status(self) -> None:
        bar = ttk.Frame(self, relief="sunken", borderwidth=1)
        bar.pack(fill=tk.X, side=tk.BOTTOM)
        ttk.Label(bar, textvariable=self.status_var, style="Status.TLabel", anchor="w").pack(
            side=tk.LEFT, fill=tk.X, expand=True
        )
        ttk.Label(
            bar,
            text="单进程数据库：修改前请先停止正在使用该库的服务",
            style="Warn.TLabel",
            padding=(8, 3),
        ).pack(side=tk.RIGHT)

    def _bind_shortcuts(self) -> None:
        self.bind("<Control-o>", lambda _event: self.choose_database())
        self.bind("<Control-n>", lambda _event: self.new_record())
        self.bind("<Control-e>", lambda _event: self.edit_record())
        self.bind("<F5>", lambda _event: self.reload_database())
        self.bind("<Control-f>", lambda _event: self._focus_query())

    # ------------------------------------------------------------ 打开/刷新

    def _show_welcome(self) -> None:
        self._set_status("请打开一个 jsonlite_engine 数据库目录开始管理")
        self.db_path_var.set("未打开数据库")

    def choose_database(self) -> None:
        initial = self.manager.root if self.manager else (ROOT / "database")
        path = filedialog.askdirectory(
            title="选择 jsonlite_engine 数据库目录",
            initialdir=str(initial),
            mustexist=False,
            parent=self,
        )
        if path:
            self.open_database(path)

    def open_database(self, path: str | Path) -> None:
        target = Path(path).expanduser()
        if not target.is_dir():
            if not messagebox.askyesno(
                "新建数据库",
                f"目录不存在：\n{target}\n\n是否创建这个空数据库目录？",
                parent=self,
            ):
                return
        try:
            manager = DatabaseTool(target, auto_migrate_blobs=False)
        except Exception as error:
            messagebox.showerror("打开失败", str(error), parent=self)
            return
        old = self.manager
        self.manager = manager
        if old is not None:
            try:
                old.close()
            except Exception:
                pass
        self.current_table = None
        self.schema = None
        self.records = []
        self.total = 0
        self.offset = 0
        self.query_var.set("")
        self.sort_var.set(NO_SORT)
        self.reverse_var.set(False)
        self.title(f"{APP_TITLE} — {manager.root}")
        self.db_path_var.set(str(manager.root))
        self.refresh_tables()
        self._set_status(f"已打开 {manager.root}")

    def reload_database(self) -> None:
        if not self.manager:
            self._show_welcome()
            return
        table = self.current_table
        try:
            self.manager.refresh()
        except Exception as error:
            messagebox.showerror("重新加载失败", str(error), parent=self)
            return
        self._set_status("已从磁盘重新加载")
        self.refresh_tables(select=table)

    def refresh_tables(self, select: str | None = None) -> None:
        self.table_tree.delete(*self.table_tree.get_children())
        if not self.manager:
            self.table_count_label.configure(text="")
            return
        try:
            items = self.manager.tables()
        except Exception as error:
            messagebox.showerror("读取表失败", str(error), parent=self)
            return
        for item in items:
            self.table_tree.insert(
                "",
                tk.END,
                iid=item["name"],
                values=(item["name"], item["count"], item["columns"]),
            )
        self.table_count_label.configure(text=f"{len(items)} 张表")
        if not items:
            self.current_table = None
            self.schema = None
            self.records = []
            self.total = 0
            self._clear_records()
            self._set_schema_text("这个数据库还没有表。点击工具栏“新建表”开始。")
            self._update_action_states()
            return

        target = select if select in [item["name"] for item in items] else items[0]["name"]
        self._loading_table = True
        try:
            self.table_tree.selection_set(target)
            self.table_tree.focus(target)
            self.table_tree.see(target)
        finally:
            self._loading_table = False
        self._load_table(target)

    def _on_table_select(self, _event=None) -> None:
        if self._loading_table:
            return
        selection = self.table_tree.selection()
        if not selection:
            return
        name = selection[0]
        if name != self.current_table:
            self._load_table(name)

    def _load_table(self, name: str) -> None:
        if not self.manager:
            return
        try:
            schema = self.manager.table_info(name)
        except Exception as error:
            messagebox.showerror("读取表结构失败", str(error), parent=self)
            return
        self.current_table = name
        self.schema = schema
        self.offset = 0
        self.query_var.set("")
        self.sort_var.set(NO_SORT)
        self.reverse_var.set(False)

        sortable = [column for column in schema["columns"] if column not in schema.get("blob_columns", [])]
        self.sort_combo.configure(values=(NO_SORT, *sortable))
        self._refresh_structure()
        self.refresh_records(reset_offset=True)
        self._set_status(f"{name}：{schema.get('count', 0)} 条记录，{len(schema.get('columns', []))} 列")
        self._update_action_states()

    def refresh_records(self, reset_offset: bool = False) -> None:
        if not self.manager or not self.current_table or not self.schema:
            self._clear_records()
            return
        try:
            query = parse_query(self.query_var.get())
            total = self.manager.count(self.current_table, query)
        except Exception as error:
            messagebox.showerror("查询失败", str(error), parent=self)
            return

        self.total = total
        size = self._page_size()
        if reset_offset:
            self.offset = 0
        if self.offset >= total and total > 0:
            self.offset = ((total - 1) // size) * size
        if self.offset < 0:
            self.offset = 0

        sort_value = self.sort_var.get()
        sort_by = None if sort_value in ("", NO_SORT) else sort_value
        try:
            records = self.manager.records(
                self.current_table,
                query,
                sort_by=sort_by,
                reverse=self.reverse_var.get(),
                limit=size,
                offset=self.offset,
            )
        except Exception as error:
            messagebox.showerror("读取记录失败", str(error), parent=self)
            return
        self.records = records
        self._render_records()
        start = self.offset + 1 if total else 0
        end = self.offset + len(records)
        self.page_info_var.set(f"共 {total} 条 · 当前 {start}-{end}")
        self.btn_prev.state(["!disabled"] if self.offset > 0 else ["disabled"])
        self.btn_next.state(["!disabled"] if self.offset + size < total else ["disabled"])
        if total == 0:
            hint = "没有匹配的记录。"
        elif self.schema.get("blob_columns"):
            hint = "📎 表示字段已外置到 blob；双击记录会读取完整原文。 双击一行编辑，右键可复制或删除。"
        else:
            hint = "双击一行编辑完整 JSON；右键可复制或删除。"
        self.empty_hint.configure(text=hint)
        self.empty_hint.lift()
        self._update_action_states()

    def _render_records(self) -> None:
        tree = self.record_tree
        tree.delete(*tree.get_children())
        columns = ["_id", *self.schema["columns"]] if self.schema else ["_id"]
        tree.configure(columns=columns, displaycolumns=columns)
        for column in columns:
            tree.heading(
                column,
                text=column,
                command=lambda col=column: self._sort_by_heading(col),
            )
            width = self._column_width(column)
            tree.column(column, width=width, minwidth=60, anchor="w", stretch=False)

        for index, record in enumerate(self.records):
            values = [cell_text(record.get("_id", ""))]
            for column in columns[1:]:
                values.append(cell_text(record.get(column)))
            tags = ["odd"] if index % 2 else []
            tree.insert("", tk.END, iid=str(index), values=values, tags=tags)
        if self.records:
            self.record_tree.selection_set(self.record_tree.get_children()[:1])

    @staticmethod
    def _column_width(column: str) -> int:
        if column == "_id":
            return 285
        if column in ("title", "name", "username", "display_name"):
            return 200
        if column in ("content", "excerpt", "description", "bio"):
            return 300
        if column.endswith("_at") or column.endswith("_id"):
            return 180
        if column in (
            "views",
            "reply_count",
            "like_count",
            "hot_score",
            "floor",
            "sort_order",
            "count",
            "status",
            "role",
        ):
            return 100
        return 150

    def _clear_records(self) -> None:
        if hasattr(self, "record_tree"):
            self.record_tree.delete(*self.record_tree.get_children())
            self.record_tree.configure(columns=(), displaycolumns=())
        self.records = []
        self.total = 0
        self.page_info_var.set("—")

    def _sort_by_heading(self, column: str) -> None:
        if not self.schema:
            return
        if column == "_id":
            self._set_status("_id 不是表列，不能作为排序字段")
            return
        if column in self.schema.get("blob_columns", []):
            messagebox.showinfo("不能排序", f"“{column}”是 blob 列，不能查询或排序。", parent=self)
            return
        if self.sort_var.get() == column:
            self.reverse_var.set(not self.reverse_var.get())
        else:
            self.sort_var.set(column)
            self.reverse_var.set(False)
        self.refresh_records(reset_offset=True)

    # ------------------------------------------------------------ 分页/筛选

    def _page_size(self) -> int:
        try:
            size = int(self.page_size_var.get())
        except ValueError:
            size = 50
        return min(500, max(1, size))

    def apply_filter(self) -> None:
        if not self.current_table:
            return
        try:
            parse_query(self.query_var.get())
        except ValueError as error:
            messagebox.showerror("查询条件错误", str(error), parent=self)
            return
        self.refresh_records(reset_offset=True)

    def clear_filter(self) -> None:
        self.query_var.set("")
        self.refresh_records(reset_offset=True)

    def prev_page(self) -> None:
        self.offset = max(0, self.offset - self._page_size())
        self.refresh_records()

    def next_page(self) -> None:
        self.offset += self._page_size()
        self.refresh_records()

    def _focus_query(self) -> None:
        self.notebook.select(self.data_tab)
        self.query_entry.focus_set()
        self.query_entry.selection_range(0, tk.END)

    # ------------------------------------------------------------ 记录操作

    def _selected_indices(self) -> list[int]:
        result = []
        for item in self.record_tree.selection():
            try:
                index = int(item)
            except ValueError:
                continue
            if 0 <= index < len(self.records):
                result.append(index)
        return result

    def _selected_record(self) -> dict | None:
        indices = self._selected_indices()
        if not indices:
            return None
        return self.records[indices[0]]

    def _on_record_double_click(self, event) -> None:
        item = self.record_tree.identify_row(event.y)
        if item:
            self.record_tree.selection_set(item)
            self.edit_record()

    def _on_record_context(self, event) -> None:
        item = self.record_tree.identify_row(event.y)
        if not item:
            return
        self.record_tree.selection_set(item)
        try:
            self.context_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.context_menu.grab_release()

    def new_record(self) -> None:
        if not self._require_table():
            return
        document = {column: None for column in self.schema["columns"]}
        self._open_record_editor(None, document)

    def edit_record(self) -> None:
        record = self._selected_record()
        if record is None:
            messagebox.showinfo("编辑记录", "请先在右侧列表中选择一条记录。", parent=self)
            return
        self._open_record_editor(record, None)

    def _open_record_editor(self, record: dict | None, document: dict | None) -> None:
        if not self.manager or not self.current_table or not self.schema:
            return
        table = self.current_table
        record_id = record.get("_id") if record else None
        try:
            if record is not None:
                document = self.manager.get_record(table, record_id, resolve_blobs=True)
                if document is None:
                    messagebox.showwarning("记录不存在", "这条记录可能已被删除。", parent=self)
                    self.refresh_records()
                    return
        except Exception as error:
            messagebox.showerror("读取记录失败", str(error), parent=self)
            return
        if document is None:
            document = {}

        dialog = tk.Toplevel(self)
        dialog.title(("新增记录" if record is None else "编辑记录") + f" — {table}")
        self._place_dialog(dialog, 860, 690)
        dialog.minsize(620, 440)
        dialog.transient(self)
        dialog.grab_set()

        header = ttk.Frame(dialog, padding=(12, 10, 12, 4))
        header.pack(fill=tk.X)
        ttk.Label(
            header,
            text=(
                "勾选/填写列值后保存；支持任意 JSON 值。超过 150 字符的字符串会自动外置为 blob。"
                if record is None
                else "编辑完整 JSON；未改动的大字段不会重写。删除键值等于清空为 null。"
            ),
            style="Muted.TLabel",
            wraplength=770,
        ).pack(anchor="w")
        ttk.Label(
            header,
            text="列：" + ", ".join(self.schema["columns"]),
            style="Muted.TLabel",
            wraplength=770,
        ).pack(anchor="w", pady=(4, 0))
        if record_id:
            ttk.Label(header, text=f"_id：{record_id}", font=MONO_FONT, style="Muted.TLabel").pack(
                anchor="w", pady=(4, 0)
            )

        body = ttk.Frame(dialog, padding=(12, 4, 12, 4))
        body.pack(fill=tk.BOTH, expand=True)
        text = ScrolledText(
            body,
            wrap="none",
            undo=True,
            font=MONO_FONT,
            background="#fbfcfd",
            relief="flat",
            borderwidth=1,
        )
        text.pack(fill=tk.BOTH, expand=True)
        text.insert("1.0", json_text(document))

        buttons = ttk.Frame(dialog, padding=(12, 4, 12, 10))
        buttons.pack(fill=tk.X)

        def format_json() -> None:
            try:
                value = json.loads(text.get("1.0", "end-1c"))
            except json.JSONDecodeError as error:
                messagebox.showerror("JSON 格式错误", str(error), parent=dialog)
                return
            text.delete("1.0", tk.END)
            text.insert("1.0", json_text(value))

        def save() -> None:
            try:
                value = json.loads(text.get("1.0", "end-1c"))
            except json.JSONDecodeError as error:
                messagebox.showerror("JSON 格式错误", str(error), parent=dialog)
                return
            if not isinstance(value, dict):
                messagebox.showerror("保存失败", "顶层必须是 JSON 对象。", parent=dialog)
                return
            try:
                if record is None:
                    created = self.manager.insert_record(table, value)
                    new_id = created.get("_id", "")
                    message = f"新增成功：{new_id}"
                else:
                    self.manager.update_record(table, record_id, value)
                    message = "保存成功"
            except Exception as error:
                messagebox.showerror("保存失败", str(error), parent=dialog)
                return
            dialog.destroy()
            self.refresh_tables(select=table)
            self._set_status(message)

        ttk.Button(buttons, text="格式化", command=format_json).pack(side=tk.LEFT)
        ttk.Button(buttons, text="取消", command=dialog.destroy).pack(side=tk.RIGHT)
        ttk.Button(buttons, text="保存", command=save).pack(side=tk.RIGHT, padx=(0, 6))
        ttk.Label(buttons, text="Ctrl+Enter 保存", style="Muted.TLabel").pack(side=tk.RIGHT, padx=(0, 12))
        dialog.bind("<Control-Return>", lambda _event: save())
        dialog.bind("<Escape>", lambda _event: dialog.destroy())
        text.focus_set()

    def delete_records(self) -> None:
        indices = self._selected_indices()
        if not indices:
            messagebox.showinfo("删除记录", "请先在右侧列表中选择要删除的记录。", parent=self)
            return
        ids = [self.records[index]["_id"] for index in indices]
        count = len(ids)
        if not messagebox.askyesno(
            "删除记录",
            f"确定删除选中的 {count} 条记录吗？此操作不可撤销。",
            parent=self,
        ):
            return
        try:
            deleted = self.manager.delete_records(self.current_table, ids)
        except Exception as error:
            messagebox.showerror("删除失败", str(error), parent=self)
            return
        self.refresh_tables(select=self.current_table)
        self._set_status(f"已删除 {deleted} 条记录")

    def copy_record_json(self) -> None:
        record = self._selected_record()
        if record is None:
            return
        try:
            full = self.manager.get_record(self.current_table, record["_id"], resolve_blobs=True)
        except Exception as error:
            messagebox.showerror("读取记录失败", str(error), parent=self)
            return
        self.clipboard_clear()
        self.clipboard_append(json_text(full if full is not None else record))
        self._set_status("记录 JSON 已复制到剪贴板")

    def copy_record_id(self) -> None:
        record = self._selected_record()
        if record is None:
            return
        self.clipboard_clear()
        self.clipboard_append(str(record.get("_id", "")))
        self._set_status("_id 已复制到剪贴板")

    # ------------------------------------------------------------ 表管理

    def new_table(self) -> None:
        if not self.manager:
            messagebox.showinfo("新建表", "请先打开一个数据库。", parent=self)
            return
        TableDialog(self, self.manager)

    def _require_table(self) -> bool:
        if not self.manager:
            messagebox.showinfo("操作提示", "请先打开一个数据库。", parent=self)
            return False
        if not self.current_table or not self.schema:
            messagebox.showinfo("操作提示", "请先在左侧选择一张数据表。", parent=self)
            return False
        return True

    def add_column(self) -> None:
        if not self._require_table():
            return
        name = simpledialog.askstring("添加列", f"为表 {self.current_table} 添加列名：", parent=self)
        if not name:
            return
        table = self.current_table
        try:
            self.manager.add_column(table, name)
        except Exception as error:
            messagebox.showerror("添加列失败", str(error), parent=self)
            return
        self.refresh_tables(select=table)
        self._set_status(f"已添加列 {name.strip()}")

    def create_index(self) -> None:
        if not self._require_table():
            return
        columns = [c for c in self.schema["columns"] if c not in self.schema.get("blob_columns", [])]
        column = simpledialog.askstring(
            "创建索引",
            "列名（可用：" + ", ".join(columns) + "）：",
            parent=self,
        )
        if not column:
            return
        column = column.strip()
        if column not in columns:
            messagebox.showerror("创建索引失败", f"列不存在或不能建索引：{column}", parent=self)
            return
        order = messagebox.askyesno(
            "创建索引",
            "是否同时建立有序索引（order）？\n\n是：支持排序和范围查询\n否：只建等值查询的 hash 索引",
            parent=self,
        )
        try:
            self.manager.create_index(self.current_table, column, order=order)
        except Exception as error:
            messagebox.showerror("创建索引失败", str(error), parent=self)
            return
        self._refresh_structure()
        self._set_status(f"已为 {column} 创建索引")

    def set_unique_columns(self) -> None:
        if not self._require_table():
            return
        current = ", ".join(self.schema.get("unique_columns", []))
        text = simpledialog.askstring(
            "设置唯一列",
            "唯一列（逗号分隔，留空表示取消唯一约束）：",
            initialvalue=current,
            parent=self,
        )
        if text is None:
            return
        columns = split_columns(text)
        if not messagebox.askyesno(
            "设置唯一列",
            "唯一约束需要重建索引；如果存量数据存在重复值会失败。\n\n继续吗？",
            parent=self,
        ):
            return
        table = self.current_table
        try:
            self.manager.set_unique_columns(table, columns)
        except Exception as error:
            messagebox.showerror("设置唯一列失败", str(error), parent=self)
            return
        self.refresh_tables(select=table)
        self._set_status("唯一列已更新")

    def drop_table(self) -> None:
        if not self._require_table():
            return
        table = self.current_table
        confirm = simpledialog.askstring(
            "删除表",
            f"这会删除表 “{table}” 的全部记录、索引和 blob 文件。\n请输入表名确认：",
            parent=self,
        )
        if confirm is None:
            return
        if confirm.strip() != table:
            messagebox.showwarning("已取消", "输入的表名不匹配，未删除。", parent=self)
            return
        try:
            self.manager.drop_table(table)
        except Exception as error:
            messagebox.showerror("删除表失败", str(error), parent=self)
            return
        self.current_table = None
        self.schema = None
        self.records = []
        self.total = 0
        self._clear_records()
        self.refresh_tables()
        self._set_status(f"已删除表 {table}")

    # ------------------------------------------------------------ 结构/blob/统计

    def show_structure_tab(self) -> None:
        self.notebook.select(self.structure_tab)

    def _refresh_structure(self) -> None:
        if not self.manager or not self.current_table:
            self._set_schema_text("请选择一张表。")
            return
        try:
            info = self.manager.table_info(self.current_table)
        except Exception as error:
            self._set_schema_text(f"读取失败：{error}")
            return
        self.schema = info
        indexes = info.get("indexes", {})
        blob_columns = info.get("blob_columns", [])
        blob_stats = info.get("blob_stats", {})
        lines = [
            f"表名      {info.get('table', self.current_table)}",
            f"路径      {info.get('path', '')}",
            f"记录数    {info.get('count', 0)}",
            f"列数      {len(info.get('columns', []))}",
            f"唯一列    {', '.join(info.get('unique_columns', [])) or '（无）'}",
            f"blob 列   {', '.join(blob_columns) or '（无）'}",
            f"blob 文件 {blob_stats.get('count', 0)} 个，{format_bytes(blob_stats.get('bytes', 0))}",
            f"blob 目录 {blob_stats.get('path', '')}",
            "",
            "列：",
        ]
        lines += [f"  - {column}" for column in info.get("columns", [])]
        lines.append("")
        lines.append("索引：")
        hash_indexes = indexes.get("hash", {})
        order_indexes = indexes.get("order", {})
        if not hash_indexes and not order_indexes:
            lines.append("  （无）")
        for column, count in sorted(hash_indexes.items()):
            lines.append(f"  hash   {column:<20} {count} 条")
        for column, count in sorted(order_indexes.items()):
            lines.append(f"  order  {column:<20} {count} 条")
        self._set_schema_text("\n".join(lines))

    def _set_schema_text(self, text: str) -> None:
        self.schema_text.configure(state=tk.NORMAL)
        self.schema_text.delete("1.0", tk.END)
        self.schema_text.insert("1.0", text)
        self.schema_text.configure(state=tk.DISABLED)

    def migrate_blobs(self) -> None:
        table = self.current_table if self.manager else None
        if not table:
            if not messagebox.askyesno(
                "迁移 blob", "当前没有选中表，是否迁移整个数据库的所有表？", parent=self
            ):
                return
        elif not messagebox.askyesno(
            "迁移 blob",
            f"将表 {table} 中超过 150 字符的内联字符串迁移为 blob 文件。\n\n继续吗？",
            parent=self,
        ):
            return
        try:
            count = self.manager.migrate_blobs(table)
        except Exception as error:
            messagebox.showerror("迁移失败", str(error), parent=self)
            return
        self.refresh_tables(select=table)
        self._set_status(f"迁移完成：{count} 个字段已外置")
        messagebox.showinfo("迁移 blob", f"已外置 {count} 个长字段。", parent=self)

    def gc_blobs(self) -> None:
        table = self.current_table if self.manager else None
        target = f"表 {table}" if table else "整个数据库"
        if not messagebox.askyesno(
            "回收 blob",
            f"将删除{target}中不再被任何记录引用的 blob 文件。\n\n继续吗？",
            parent=self,
        ):
            return
        try:
            count = self.manager.gc_blobs(table)
        except Exception as error:
            messagebox.showerror("回收失败", str(error), parent=self)
            return
        self._refresh_structure()
        self.refresh_records()
        self._set_status(f"回收完成：删除 {count} 个无引用 blob 文件")
        messagebox.showinfo("回收 blob", f"已删除 {count} 个无引用 blob 文件。", parent=self)

    def show_stats(self) -> None:
        if not self.manager:
            messagebox.showinfo("数据库统计", "请先打开一个数据库。", parent=self)
            return
        try:
            stats = self.manager.stats()
        except Exception as error:
            messagebox.showerror("统计失败", str(error), parent=self)
            return
        messagebox.showinfo(
            "数据库统计",
            f"数据库目录：{stats['root']}\n\n"
            f"表数量：{stats['tables']}\n"
            f"记录总数：{stats['records']}\n"
            f"含 blob 的列：{stats['blob_columns']}\n"
            f"磁盘占用：{format_bytes(stats['disk'])}",
            parent=self,
        )

    # ------------------------------------------------------------ 导入/导出

    def export_table(self) -> None:
        if not self._require_table():
            return
        try:
            query = parse_query(self.query_var.get())
        except ValueError as error:
            messagebox.showerror("查询条件错误", str(error), parent=self)
            return
        path = filedialog.asksaveasfilename(
            title="导出当前表",
            defaultextension=".json",
            initialfile=f"{self.current_table}-export.json",
            filetypes=(("JSON 文件", "*.json"), ("所有文件", "*.*")),
            parent=self,
        )
        if not path:
            return
        resolve = messagebox.askyesno(
            "导出当前表",
            '是否展开 blob 大字段原文？\n\n是：导出完整内容，文件可能较大\n否：保留 {"$blob": ...} 链接',
            parent=self,
        )
        sort_value = self.sort_var.get()
        sort_by = None if sort_value in ("", NO_SORT) else sort_value
        try:
            records = self.manager.records(
                self.current_table,
                query,
                sort_by=sort_by,
                reverse=self.reverse_var.get(),
                limit=None,
                offset=0,
                resolve_blobs=resolve,
            )
            Path(path).write_text(json_text(records) + "\n", encoding="utf-8")
        except Exception as error:
            messagebox.showerror("导出失败", str(error), parent=self)
            return
        self._set_status(f"已导出 {len(records)} 条记录到 {path}")
        messagebox.showinfo("导出完成", f"已导出 {len(records)} 条记录。", parent=self)

    def import_table(self) -> None:
        if not self._require_table():
            return
        path = filedialog.askopenfilename(
            title="从 JSON 导入",
            filetypes=(("JSON 文件", "*.json"), ("所有文件", "*.*")),
            parent=self,
        )
        if not path:
            return
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
        except Exception as error:
            messagebox.showerror("导入失败", f"无法读取 JSON：{error}", parent=self)
            return
        if isinstance(data, dict) and isinstance(data.get("records"), list):
            data = data["records"]
        if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
            messagebox.showerror(
                "导入失败",
                '文件内容应为记录对象数组，例如：\n[{"name": "a"}, {"name": "b"}]',
                parent=self,
            )
            return
        if not messagebox.askyesno(
            "导入记录",
            f"将向表 {self.current_table} 导入 {len(data)} 条记录。\n"
            "遇到未知列、_id 重复或唯一列冲突的记录会跳过。\n\n继续吗？",
            parent=self,
        ):
            return
        inserted = 0
        errors: list[str] = []
        for index, document in enumerate(data, 1):
            try:
                self.manager.insert_record(self.current_table, document)
                inserted += 1
            except Exception as error:
                if len(errors) < 6:
                    errors.append(f"第 {index} 条：{error}")
        self.refresh_tables(select=self.current_table)
        self._set_status(f"导入完成：成功 {inserted} 条，失败 {len(data) - inserted} 条")
        detail = f"成功导入 {inserted} 条，失败 {len(data) - inserted} 条。"
        if errors:
            detail += "\n\n前几条错误：\n" + "\n".join(errors)
        messagebox.showinfo("导入完成", detail, parent=self)

    # ------------------------------------------------------------ 其他

    def open_data_dir(self) -> None:
        if not self.manager:
            return
        path = str(self.manager.root)
        try:
            if sys.platform == "win32":
                os.startfile(path)  # type: ignore[attr-defined]
            elif sys.platform == "darwin":
                subprocess.Popen(["open", path])
            else:
                subprocess.Popen(["xdg-open", path])
        except Exception as error:
            messagebox.showerror("打开目录失败", str(error), parent=self)

    def show_help(self) -> None:
        messagebox.showinfo(
            "使用说明",
            "1. 文件 → 打开数据库，选择 jsonlite_engine 数据库根目录（例如 database/forum）。\n"
            "2. 左侧选择表，右侧浏览记录；双击行或 Ctrl+E 编辑完整 JSON。\n"
            "3. 查询框支持 jsonlite_engine 查询对象，例如：\n"
            '   {"status": "active"} 或 {"created_at": {"$gte": "2026-01-01"}}\n'
            "4. blob 列在列表中显示为 📎 链接，双击记录会读取完整原文；\n"
            "   编辑保存时未改动的大字段不会重写，删除/编辑后会自动回收旧 blob。\n"
            "5. 表结构页可以添加列、建索引、设置唯一列和删除表。\n\n"
            "注意：jsonlite_engine 是单进程数据库，修改前请先停止正在使用该库的服务。",
            parent=self,
        )

    def show_about(self) -> None:
        messagebox.showinfo(
            "关于",
            f"{APP_TITLE}\n\n"
            "基于 Python 标准库 Tkinter 与 jsonlite_engine。\n"
            "支持文件布局 / snapshot 布局、索引、唯一列和 blob 大字段。",
            parent=self,
        )

    def _place_dialog(self, dialog: tk.Toplevel, width: int, height: int) -> None:
        """把对话框放在主窗口中间，并保证不超出屏幕。"""
        screen_w = self.winfo_screenwidth()
        screen_h = self.winfo_screenheight()
        width = min(width, max(520, screen_w - 100))
        height = min(height, max(420, screen_h - 140))
        left = self.winfo_rootx() + max(0, (self.winfo_width() - width) // 2)
        top = self.winfo_rooty() + max(0, (self.winfo_height() - height) // 2)
        left = max(10, min(left, screen_w - width - 20))
        top = max(10, min(top, screen_h - height - 40))
        dialog.geometry(f"{width}x{height}+{left}+{top}")

    def _set_status(self, text: str) -> None:
        self.status_var.set(text)

    def _update_action_states(self) -> None:
        if not hasattr(self, "btn_new"):
            return
        has_table = bool(self.manager and self.current_table)
        has_selection = bool(self._selected_indices()) if has_table else False

        def set_state(button, enabled):
            button.state(["!disabled"] if enabled else ["disabled"])

        set_state(self.btn_new, has_table)
        set_state(self.btn_edit, has_selection)
        set_state(self.btn_delete, has_selection)
        set_state(self.btn_export, has_table)
        set_state(self.btn_new_table, bool(self.manager))

    def on_close(self) -> None:
        if self.manager is not None:
            try:
                self.manager.close()
            except Exception:
                pass
        self.destroy()


class TableDialog(tk.Toplevel):
    def __init__(self, app: DbManagerApp, manager: DatabaseTool) -> None:
        super().__init__(app)
        self.app = app
        self.manager = manager
        self.title("新建表")
        app._place_dialog(self, 560, 480)
        self.minsize(440, 380)
        self.transient(app)
        self.grab_set()

        frame = ttk.Frame(self, padding=14)
        frame.pack(fill=tk.BOTH, expand=True)

        ttk.Label(frame, text="表名").pack(anchor="w")
        self.name_var = tk.StringVar()
        self.name_entry = ttk.Entry(frame, textvariable=self.name_var)
        self.name_entry.pack(fill=tk.X, pady=(3, 10))

        ttk.Label(frame, text="列（每行一个，或用逗号分隔）").pack(anchor="w")
        self.columns_text = ScrolledText(
            frame, height=9, font=MONO_FONT, undo=True, relief="flat", borderwidth=1
        )
        self.columns_text.pack(fill=tk.BOTH, expand=True, pady=(3, 10))

        ttk.Label(frame, text="唯一列（可选，逗号分隔）").pack(anchor="w")
        self.unique_var = tk.StringVar()
        ttk.Entry(frame, textvariable=self.unique_var).pack(fill=tk.X, pady=(3, 12))

        buttons = ttk.Frame(frame)
        buttons.pack(fill=tk.X)
        ttk.Button(buttons, text="取消", command=self.destroy).pack(side=tk.RIGHT)
        ttk.Button(buttons, text="创建", command=self.create).pack(side=tk.RIGHT, padx=(0, 6))
        ttk.Label(buttons, text="示例：name, value, created_at", style="Muted.TLabel").pack(side=tk.LEFT)
        self.bind("<Escape>", lambda _event: self.destroy())
        self.after(50, self.name_entry.focus_set)

    def create(self) -> None:
        name = self.name_var.get().strip()
        columns = split_columns(self.columns_text.get("1.0", "end-1c"))
        unique = split_columns(self.unique_var.get())
        if not valid_table_name(name):
            messagebox.showerror("创建失败", "表名只能包含字母、数字、下划线或连字符。", parent=self)
            return
        if not columns:
            messagebox.showerror("创建失败", "至少需要一个列。", parent=self)
            return
        unknown = [column for column in unique if column not in columns]
        if unknown:
            messagebox.showerror("创建失败", "唯一列必须在列列表中：" + ", ".join(unknown), parent=self)
            return
        try:
            self.manager.create_table(name, columns, unique)
        except Exception as error:
            messagebox.showerror("创建失败", str(error), parent=self)
            return
        self.destroy()
        self.app.refresh_tables(select=name)
        self.app._set_status(f"已创建表 {name}")


def main() -> None:
    path = sys.argv[1] if len(sys.argv) > 1 else None
    app = DbManagerApp(db_path=path)
    app.mainloop()


if __name__ == "__main__":
    main()
