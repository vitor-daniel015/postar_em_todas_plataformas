import express from "express";
import { Pool } from "pg";

const app = express();
app.use(express.json({ limit: "2mb" }));

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

app.get("/health", (_, res) => res.json({ ok: true, service: "worker" }));

app.post("/publish/:id", async (req, res) => {
  const id = Number(req.params.id);

  const client = await pool.connect();
  try {
    await client.query("begin");

    const { rows } = await client.query(
      "select * from posts_queue where id=$1 for update",
      [id]
    );

    if (!rows.length) {
      await client.query("rollback");
      return res.status(404).json({ error: "not_found" });
    }

    const post = rows[0];

    if (!["PENDING", "FAILED"].includes(post.status)) {
      await client.query("rollback");
      return res.json({ ok: true, note: `ignored status=${post.status}` });
    }

    await client.query(
      "update posts_queue set status='DONE', attempts=attempts+1, result=$2, error_log=null where id=$1",
      [id, { ok: true, note: "pipeline ok (sem publicar ainda)" }]
    );

    await client.query("commit");

    res.json({ ok: true, finalStatus: "DONE", id });
  } catch (e) {
    try { await client.query("rollback"); } catch {}
    res.status(500).json({ error: String(e?.message || e) });
  } finally {
    client.release();
  }
});

app.listen(8080, () => {
  console.log("worker listening on 8080");
});
