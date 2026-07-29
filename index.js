import express from "express";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { z } from "zod";

const B24_WEBHOOK = (process.env.B24_WEBHOOK_URL || "").replace(/\/+$/, "");
const CONNECTOR_SECRET = process.env.CONNECTOR_SECRET; // секретный кусок URL

if (!B24_WEBHOOK) {
  console.error("ОШИБКА: не задана переменная окружения B24_WEBHOOK_URL");
  process.exit(1);
}
if (!CONNECTOR_SECRET) {
  console.error("ОШИБКА: не задана переменная окружения CONNECTOR_SECRET");
  process.exit(1);
}

/* ------------------------------------------------------------------ */
/* Клиент Битрикс24 REST: троттлинг ~2 запроса/сек + ретраи            */
/* ------------------------------------------------------------------ */

let lastCall = 0;
async function throttle() {
  const wait = 500 - (Date.now() - lastCall);
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  lastCall = Date.now();
}

async function b24(method, params = {}, attempt = 0) {
  await throttle();
  const res = await fetch(`${B24_WEBHOOK}/${method}.json`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(params),
  });

  const text = await res.text();
  let data;
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { raw: text };
  }

  const limited =
    res.status === 503 ||
    data.error === "QUERY_LIMIT_EXCEEDED" ||
    data.error === "OPERATION_TIME_LIMIT";

  if (limited && attempt < 3) {
    await new Promise((r) => setTimeout(r, 1000 * (attempt + 1)));
    return b24(method, params, attempt + 1);
  }

  if (!res.ok || data.error) {
    throw new Error(
      `Bitrix24 ${method} error: ${data.error || res.status} — ${
        data.error_description || text.slice(0, 300)
      }`
    );
  }
  return data;
}

/** Постраничная выборка списковых методов (crm.*.list, user.get и т.п.) */
async function b24List(method, params = {}, limit = 50) {
  const out = [];
  let start = 0;
  while (out.length < limit) {
    const data = await b24(method, { ...params, start });
    const chunk = Array.isArray(data.result) ? data.result : [];
    out.push(...chunk);
    if (data.next === undefined || chunk.length === 0) break;
    start = data.next;
  }
  return out.slice(0, limit);
}

const CRM = {
  deal: "crm.deal",
  lead: "crm.lead",
  contact: "crm.contact",
  company: "crm.company",
};

function ok(payload) {
  return {
    content: [
      {
        type: "text",
        text:
          typeof payload === "string"
            ? payload
            : JSON.stringify(payload, null, 2),
      },
    ],
  };
}

/* ------------------------------------------------------------------ */
/* Инструменты                                                         */
/* ------------------------------------------------------------------ */

function buildServer() {
  const server = new McpServer({ name: "bitrix24", version: "1.0.0" });

  const entity = z
    .enum(["deal", "lead", "contact", "company"])
    .describe("Сущность CRM: deal — сделка, lead — лид, contact — контакт, company — компания");

  /* ---------------------------- CRM ---------------------------- */

  server.registerTool(
    "b24_crm_list",
    {
      title: "Список сущностей CRM",
      description:
        "Список сделок, лидов, контактов или компаний. filter — как в REST Битрикса, ключи можно с префиксами: {\"STAGE_ID\":\"C1:NEW\", \">=DATE_CREATE\":\"2026-01-01\", \"%TITLE\":\"участок\"}. select — список полей, по умолчанию основные. Пользовательские поля называются UF_CRM_* — их имена смотри через b24_crm_fields.",
      inputSchema: {
        entity,
        filter: z.record(z.string(), z.any()).optional().describe("Фильтр REST Битрикса"),
        select: z.array(z.string()).optional().describe("Какие поля вернуть, например [\"ID\",\"TITLE\",\"OPPORTUNITY\",\"STAGE_ID\"]"),
        order: z.record(z.string(), z.string()).optional().describe("Сортировка, например {\"DATE_CREATE\":\"DESC\"}"),
        limit: z.number().int().min(1).max(500).optional().describe("Сколько записей вернуть, по умолчанию 50"),
      },
    },
    async ({ entity, filter, select, order, limit }) => {
      const rows = await b24List(
        `${CRM[entity]}.list`,
        {
          filter: filter || {},
          select: select || ["*"],
          order: order || { ID: "DESC" },
        },
        limit || 50
      );
      return ok({ count: rows.length, items: rows });
    }
  );

  server.registerTool(
    "b24_crm_get",
    {
      title: "Карточка CRM",
      description: "Получить одну сделку / лид / контакт / компанию по ID со всеми полями.",
      inputSchema: { entity, id: z.union([z.number(), z.string()]).describe("ID записи") },
    },
    async ({ entity, id }) => ok((await b24(`${CRM[entity]}.get`, { id })).result)
  );

  server.registerTool(
    "b24_crm_add",
    {
      title: "Создать запись CRM",
      description:
        "Создать сделку / лид / контакт / компанию. fields — поля Битрикса, например {\"TITLE\":\"Участок 12\",\"OPPORTUNITY\":1500000,\"CATEGORY_ID\":1}. Имена полей проверяй через b24_crm_fields.",
      inputSchema: {
        entity,
        fields: z.record(z.string(), z.any()).describe("Поля создаваемой записи"),
      },
    },
    async ({ entity, fields }) => {
      const r = await b24(`${CRM[entity]}.add`, { fields, params: { REGISTER_SONET_EVENT: "Y" } });
      return ok(`Создано, ID: ${r.result}`);
    }
  );

  server.registerTool(
    "b24_crm_update",
    {
      title: "Изменить запись CRM",
      description: "Обновить поля существующей сделки / лида / контакта / компании по ID.",
      inputSchema: {
        entity,
        id: z.union([z.number(), z.string()]),
        fields: z.record(z.string(), z.any()).describe("Поля, которые нужно изменить"),
      },
    },
    async ({ entity, id, fields }) => {
      await b24(`${CRM[entity]}.update`, { id, fields });
      return ok(`Обновлено: ${entity} #${id}`);
    }
  );

  server.registerTool(
    "b24_crm_fields",
    {
      title: "Поля сущности CRM",
      description:
        "Справочник полей сущности: системные и пользовательские (UF_CRM_*), их типы и списки значений. Вызывай перед созданием/фильтрацией, если не уверен в имени поля.",
      inputSchema: {
        entity,
        search: z.string().optional().describe("Необязательный фильтр по имени или заголовку поля"),
      },
    },
    async ({ entity, search }) => {
      const all = (await b24(`${CRM[entity]}.fields`)).result || {};
      const rows = Object.entries(all).map(([code, f]) => ({
        code,
        title: f.formLabel || f.title || f.listLabel || "",
        type: f.type,
        isRequired: f.isRequired || false,
        items: f.items ? f.items.map((i) => `${i.ID}=${i.VALUE}`) : undefined,
      }));
      const q = (search || "").toLowerCase();
      const filtered = q
        ? rows.filter(
            (r) => r.code.toLowerCase().includes(q) || (r.title || "").toLowerCase().includes(q)
          )
        : rows;
      return ok({ count: filtered.length, fields: filtered });
    }
  );

  server.registerTool(
    "b24_crm_stages",
    {
      title: "Воронки и стадии",
      description:
        "Список воронок (направлений) сделок и стадий внутри них, а также статусы лидов. Нужен, чтобы понимать коды вида C1:NEW перед фильтрацией и отчётами.",
      inputSchema: {},
    },
    async () => {
      let categories = [];
      try {
        categories = (await b24("crm.category.list", { entityTypeId: 2 })).result?.categories || [];
      } catch {
        try {
          categories = (await b24("crm.dealcategory.list", {})).result || [];
        } catch {
          categories = [];
        }
      }
      const statuses = await b24List("crm.status.list", { order: { SORT: "ASC" } }, 500);
      const dealStages = statuses.filter((s) => String(s.ENTITY_ID).startsWith("DEAL_STAGE"));
      const leadStatuses = statuses.filter((s) => s.ENTITY_ID === "STATUS");
      return ok({
        categories: categories.map((c) => ({ id: c.id ?? c.ID, name: c.name ?? c.NAME })),
        dealStages: dealStages.map((s) => ({
          statusId: s.STATUS_ID,
          name: s.NAME,
          entityId: s.ENTITY_ID,
          semantics: s.SEMANTICS,
        })),
        leadStatuses: leadStatuses.map((s) => ({ statusId: s.STATUS_ID, name: s.NAME })),
      });
    }
  );

  /* -------------------------- Аналитика ------------------------- */

  server.registerTool(
    "b24_funnel_report",
    {
      title: "Отчёт по воронке",
      description:
        "Сводка по сделкам: количество и сумма по каждой стадии, выигранные / проигранные / в работе, конверсия и средний чек. Период задаётся датами создания сделки.",
      inputSchema: {
        dateFrom: z.string().optional().describe("Дата создания от, формат YYYY-MM-DD"),
        dateTo: z.string().optional().describe("Дата создания до, формат YYYY-MM-DD"),
        categoryId: z.union([z.number(), z.string()]).optional().describe("ID воронки (направления), см. b24_crm_stages"),
        assignedById: z.union([z.number(), z.string()]).optional().describe("ID ответственного сотрудника"),
        maxDeals: z.number().int().min(1).max(2000).optional().describe("Потолок выборки, по умолчанию 1000"),
      },
    },
    async ({ dateFrom, dateTo, categoryId, assignedById, maxDeals }) => {
      const filter = {};
      if (dateFrom) filter[">=DATE_CREATE"] = dateFrom;
      if (dateTo) filter["<=DATE_CREATE"] = `${dateTo}T23:59:59`;
      if (categoryId !== undefined) filter.CATEGORY_ID = categoryId;
      if (assignedById !== undefined) filter.ASSIGNED_BY_ID = assignedById;

      const deals = await b24List(
        "crm.deal.list",
        {
          filter,
          select: ["ID", "STAGE_ID", "STAGE_SEMANTIC_ID", "OPPORTUNITY", "CURRENCY_ID", "CATEGORY_ID"],
          order: { ID: "DESC" },
        },
        maxDeals || 1000
      );

      const stageNames = {};
      try {
        const st = await b24List("crm.status.list", {}, 500);
        st.forEach((s) => (stageNames[s.STATUS_ID] = s.NAME));
      } catch {}

      const byStage = {};
      let won = 0, lost = 0, inWork = 0, wonSum = 0, totalSum = 0;

      for (const d of deals) {
        const amount = Number(d.OPPORTUNITY || 0);
        totalSum += amount;
        const key = d.STAGE_ID;
        byStage[key] = byStage[key] || { stageId: key, name: stageNames[key] || key, count: 0, sum: 0 };
        byStage[key].count += 1;
        byStage[key].sum += amount;

        if (d.STAGE_SEMANTIC_ID === "S") { won += 1; wonSum += amount; }
        else if (d.STAGE_SEMANTIC_ID === "F") lost += 1;
        else inWork += 1;
      }

      const closed = won + lost;
      return ok({
        period: { dateFrom: dateFrom || "начало", dateTo: dateTo || "сегодня" },
        totalDeals: deals.length,
        totalSum: Math.round(totalSum),
        won, lost, inWork,
        wonSum: Math.round(wonSum),
        conversionClosedPct: closed ? +((won / closed) * 100).toFixed(1) : null,
        conversionAllPct: deals.length ? +((won / deals.length) * 100).toFixed(1) : null,
        avgWonDeal: won ? Math.round(wonSum / won) : null,
        stages: Object.values(byStage).sort((a, b) => b.count - a.count),
        note: deals.length >= (maxDeals || 1000) ? "Достигнут потолок выборки — сузь период." : undefined,
      });
    }
  );

  /* ------------------------ Задачи и люди ----------------------- */

  server.registerTool(
    "b24_task_list",
    {
      title: "Список задач",
      description:
        "Задачи портала. filter, например: {\"RESPONSIBLE_ID\":5, \"<DEADLINE\":\"2026-08-01\", \"!STATUS\":5}. STATUS: 2 — ждёт выполнения, 3 — выполняется, 4 — ждёт контроля, 5 — завершена.",
      inputSchema: {
        filter: z.record(z.string(), z.any()).optional(),
        order: z.record(z.string(), z.string()).optional().describe("например {\"DEADLINE\":\"ASC\"}"),
        limit: z.number().int().min(1).max(200).optional(),
      },
    },
    async ({ filter, order, limit }) => {
      const out = [];
      let start = 0;
      const cap = limit || 50;
      while (out.length < cap) {
        const data = await b24("tasks.task.list", {
          filter: filter || {},
          order: order || { ID: "DESC" },
          select: ["ID", "TITLE", "STATUS", "DEADLINE", "RESPONSIBLE_ID", "CREATED_BY", "GROUP_ID"],
          start,
        });
        const chunk = data.result?.tasks || [];
        out.push(...chunk);
        if (data.next === undefined || chunk.length === 0) break;
        start = data.next;
      }
      return ok({ count: Math.min(out.length, cap), items: out.slice(0, cap) });
    }
  );

  server.registerTool(
    "b24_task_add",
    {
      title: "Создать задачу",
      description: "Создать задачу. Обязательны заголовок и ответственный (ID сотрудника, см. b24_user_list).",
      inputSchema: {
        title: z.string().describe("Название задачи"),
        responsibleId: z.union([z.number(), z.string()]).describe("ID ответственного"),
        description: z.string().optional(),
        deadline: z.string().optional().describe("Крайний срок, формат YYYY-MM-DD или YYYY-MM-DDTHH:MM:SS"),
        priority: z.enum(["0", "1", "2"]).optional().describe("0 — низкий, 1 — обычный, 2 — высокий"),
      },
    },
    async ({ title, responsibleId, description, deadline, priority }) => {
      const fields = { TITLE: title, RESPONSIBLE_ID: responsibleId };
      if (description) fields.DESCRIPTION = description;
      if (deadline) fields.DEADLINE = deadline;
      if (priority) fields.PRIORITY = priority;
      const r = await b24("tasks.task.add", { fields });
      return ok(`Задача создана, ID: ${r.result?.task?.id}`);
    }
  );

  server.registerTool(
    "b24_task_complete",
    {
      title: "Завершить задачу",
      description: "Отметить задачу выполненной по её ID.",
      inputSchema: { taskId: z.union([z.number(), z.string()]) },
    },
    async ({ taskId }) => {
      await b24("tasks.task.complete", { taskId });
      return ok(`Задача #${taskId} завершена.`);
    }
  );

  server.registerTool(
    "b24_user_list",
    {
      title: "Сотрудники",
      description: "Список пользователей портала с ID, именами и должностями. Нужен, чтобы ставить задачи и фильтровать по ответственным.",
      inputSchema: {
        search: z.string().optional().describe("Поиск по имени или фамилии"),
        activeOnly: z.boolean().optional().describe("Только активные, по умолчанию да"),
      },
    },
    async ({ search, activeOnly }) => {
      const FILTER = {};
      if (activeOnly !== false) FILTER.ACTIVE = true;
      if (search) FILTER["%NAME"] = search;
      const rows = await b24List("user.get", { FILTER }, 200);
      return ok(
        rows.map((u) => ({
          id: u.ID,
          name: [u.LAST_NAME, u.NAME].filter(Boolean).join(" "),
          position: u.WORK_POSITION || "",
          email: u.EMAIL || "",
        }))
      );
    }
  );

  /* ---------------------------- Диск ---------------------------- */

  server.registerTool(
    "b24_disk_list",
    {
      title: "Диск: содержимое",
      description:
        "Без folderId — список хранилищ Диска (общий диск, диски групп). С folderId — файлы и папки внутри папки.",
      inputSchema: {
        folderId: z.union([z.number(), z.string()]).optional().describe("ID папки; пусто — список хранилищ"),
      },
    },
    async ({ folderId }) => {
      if (folderId === undefined) {
        const st = await b24List("disk.storage.getlist", {}, 100);
        return ok(st.map((s) => ({ id: s.ID, name: s.NAME, rootFolderId: s.ROOT_OBJECT_ID, type: s.ENTITY_TYPE })));
      }
      const items = await b24List("disk.folder.getchildren", { id: folderId }, 200);
      return ok(
        items.map((i) => ({
          id: i.ID,
          name: i.NAME,
          type: i.TYPE,
          size: i.SIZE,
          updated: i.UPDATE_TIME,
        }))
      );
    }
  );

  server.registerTool(
    "b24_disk_download_link",
    {
      title: "Диск: ссылка на файл",
      description: "Получить прямую ссылку на скачивание файла Диска по его ID.",
      inputSchema: { fileId: z.union([z.number(), z.string()]) },
    },
    async ({ fileId }) => {
      const f = (await b24("disk.file.get", { id: fileId })).result;
      return ok({ name: f?.NAME, size: f?.SIZE, downloadUrl: f?.DOWNLOAD_URL, detailUrl: f?.DETAIL_URL });
    }
  );

  server.registerTool(
    "b24_disk_upload_from_url",
    {
      title: "Диск: загрузить файл по ссылке",
      description:
        "Скачать файл по внешней ссылке и положить его в папку Диска Битрикса. Ограничение — примерно 15 МБ.",
      inputSchema: {
        folderId: z.union([z.number(), z.string()]).describe("ID папки назначения"),
        url: z.string().describe("Прямая HTTPS-ссылка на файл"),
        fileName: z.string().describe("Имя файла с расширением"),
      },
    },
    async ({ folderId, url, fileName }) => {
      const r = await fetch(url);
      if (!r.ok) throw new Error(`Не удалось скачать файл: HTTP ${r.status}`);
      const buf = Buffer.from(await r.arrayBuffer());
      if (buf.length > 15 * 1024 * 1024) throw new Error("Файл больше 15 МБ — слишком большой для этого метода.");
      const res = await b24("disk.folder.uploadfile", {
        id: folderId,
        data: { NAME: fileName },
        fileContent: [fileName, buf.toString("base64")],
      });
      return ok({ id: res.result?.ID, name: res.result?.NAME, detailUrl: res.result?.DETAIL_URL });
    }
  );

  /* -------------------------- Универсал ------------------------- */

  server.registerTool(
    "b24_call",
    {
      title: "Любой метод REST Битрикса",
      description:
        "Запасной инструмент: вызвать произвольный метод REST API, если готового инструмента не хватает. Например method=\"crm.activity.list\", params={\"filter\":{\"OWNER_ID\":123}}. Полный справочник методов — в документации Битрикс24.",
      inputSchema: {
        method: z.string().describe("Имя метода без .json, например crm.timeline.comment.list"),
        params: z.record(z.string(), z.any()).optional().describe("Параметры метода"),
      },
    },
    async ({ method, params }) => {
      const data = await b24(method, params || {});
      return ok({ result: data.result, total: data.total, next: data.next });
    }
  );

  return server;
}

/* ------------------------------------------------------------------ */
/* HTTP                                                                */
/* ------------------------------------------------------------------ */

const app = express();
app.use(express.json({ limit: "25mb" }));

app.post(`/mcp/${CONNECTOR_SECRET}`, async (req, res) => {
  try {
    const server = buildServer();
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
    res.on("close", () => {
      transport.close();
      server.close();
    });
    await server.connect(transport);
    await transport.handleRequest(req, res, req.body);
  } catch (err) {
    console.error(err);
    if (!res.headersSent) {
      res.status(500).json({ error: "internal_error", message: String(err.message || err) });
    }
  }
});

app.get("/", (req, res) => {
  res.send("Bitrix24 MCP server is running.");
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Bitrix24 MCP server listening on port ${PORT}`);
});
