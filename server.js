const express = require("express");
const { spawn } = require("child_process");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const multer = require("multer");

const app = express();
const PORT = 3000;
const ROOT = __dirname;
const DIR = path.join(ROOT, "downloads");
const DB = path.join(ROOT, "database.json");

fs.mkdirSync(DIR, { recursive: true });

app.use(express.json({ limit: "30kb" }));
app.use(express.static(path.join(ROOT, "public")));

const upload = multer({
  dest: path.join(ROOT, "tmp"),
  limits: { fileSize: 8 * 1024 * 1024 }
});

const formats = {
  mp3_128: ["-x", "--audio-format", "mp3", "--audio-quality", "128K"],
  mp3_192: ["-x", "--audio-format", "mp3", "--audio-quality", "192K"],
  mp3_320: ["-x", "--audio-format", "mp3", "--audio-quality", "0"],
  m4a: ["-x", "--audio-format", "m4a"],
  wav: ["-x", "--audio-format", "wav"],
  mp4_360: ["-f", "bestvideo[height<=360]+bestaudio/best[height<=360]", "--merge-output-format", "mp4"],
  mp4_480: ["-f", "bestvideo[height<=480]+bestaudio/best[height<=480]", "--merge-output-format", "mp4"],
  mp4_720: ["-f", "bestvideo[height<=720]+bestaudio/best[height<=720]", "--merge-output-format", "mp4"],
  mp4_1080: ["-f", "bestvideo[height<=1080]+bestaudio/best[height<=1080]", "--merge-output-format", "mp4"],
  mp4_1440: ["-f", "bestvideo[height<=1440]+bestaudio/best[height<=1440]", "--merge-output-format", "mp4"],
  mp4_2160: ["-f", "bestvideo[height<=2160]+bestaudio/best[height<=2160]", "--merge-output-format", "mp4"]
};

const jobs = new Map();
const queue = [];
const MAX_RUNNING = 2;
let running = 0;

function readDB() {
  try {
    return JSON.parse(fs.readFileSync(DB, "utf8"));
  } catch {
    return { history: [], playlists: [] };
  }
}

function writeDB(data) {
  fs.writeFileSync(DB, JSON.stringify(data, null, 2));
}

function validUrl(value) {
  if (typeof value !== "string" || value.length > 3000) return false;

  try {
    const u = new URL(value);
    if (!["http:", "https:"].includes(u.protocol)) return false;

    const host = u.hostname.toLowerCase();
    if (
      host === "localhost" ||
      host.endsWith(".localhost") ||
      host === "::1" ||
      host === "127.0.0.1" ||
      host.startsWith("10.") ||
      host.startsWith("192.168.") ||
      host.startsWith("169.254.") ||
      /^172\.(1[6-9]|2\d|3[01])\./.test(host)
    ) return false;

    return true;
  } catch {
    return false;
  }
}

function run(args, timeout = 120000) {
  return new Promise((resolve, reject) => {
    const p = spawn("yt-dlp", args);
    let out = "";
    let err = "";
    const timer = setTimeout(() => {
      p.kill("SIGTERM");
      reject(new Error("Délai d'analyse dépassé."));
    }, timeout);

    p.stdout.on("data", d => out += d.toString());
    p.stderr.on("data", d => err += d.toString());
    p.on("error", e => {
      clearTimeout(timer);
      reject(e);
    });
    p.on("close", code => {
      clearTimeout(timer);
      if (code === 0) resolve(out);
      else reject(new Error(err.slice(-1200) || "Opération échouée."));
    });
  });
}

function publicJob(j) {
  return {
    id: j.id,
    title: j.title,
    format: j.format,
    status: j.status,
    progress: j.progress,
    error: j.error || null,
    filename: j.filename || null,
    download: j.status === "done" ? "/api/files/" + j.id : null
  };
}

function addHistory(j) {
  const db = readDB();
  db.history.unshift({
    id: j.id,
    title: j.title,
    filename: j.filename,
    format: j.format,
    completedAt: Date.now()
  });
  db.history = db.history.slice(0, 150);
  writeDB(db);
}

function startJob(j) {
  running++;
  j.status = "running";

  const output = path.join(DIR, j.id + "_%(title).100B.%(ext)s");
  const args = [
    "--no-playlist",
    "--newline",
    "--progress",
    "--no-warnings",
    "--print", "after_move:filepath",
    "-o", output,
    ...j.args,
    j.url
  ];

  const p = spawn("yt-dlp", args);
  j.process = p;
  let error = "";
  let buffer = "";

  function consume(chunk, isError) {
    const data = chunk.toString();
    if (isError) error += data;
    buffer += data;

    const lines = buffer.split(/\r?\n/);
    buffer = lines.pop() || "";

    for (const line of lines) {
      const match = line.match(/(\d+(?:\.\d+)?)%/);
      if (match) j.progress = Math.min(99, Number(match[1]));

      const candidate = line.trim();
      if (
        candidate.startsWith(DIR + path.sep) &&
        path.resolve(candidate).startsWith(path.resolve(DIR) + path.sep)
      ) j.file = candidate;
    }
  }

  p.stdout.on("data", d => consume(d, false));
  p.stderr.on("data", d => consume(d, true));

  p.on("error", e => {
    j.error = e.message;
    j.status = "error";
  });

  p.on("close", code => {
    running = Math.max(0, running - 1);
    delete j.process;

    if (j.cancelled) {
      j.status = "cancelled";
      if (j.file && fs.existsSync(j.file)) fs.unlinkSync(j.file);
    } else if (code === 0 && j.file && fs.existsSync(j.file)) {
      j.status = "done";
      j.progress = 100;
      j.filename = path.basename(j.file);
      addHistory(j);
    } else {
      j.status = "error";
      j.error = error.slice(-900) || "Téléchargement échoué.";
    }

    processQueue();
  });
}

function processQueue() {
  while (running < MAX_RUNNING && queue.length) {
    const id = queue.shift();
    const j = jobs.get(id);
    if (j && j.status === "queued") startJob(j);
  }
}

function createJob(url, format, title) {
  const id = crypto.randomUUID();
  const j = {
    id,
    url,
    title: String(title || "Téléchargement").slice(0, 180),
    format: formats[format].label,
    args: formats[format],
    status: "queued",
    progress: 0,
    file: null
  };
  jobs.set(id, j);
  queue.push(id);
  processQueue();
  return j;
}

app.get("/api/stats", (req, res) => {
  const db = readDB();
  res.json({
    total: db.history.length,
    running,
    queued: [...jobs.values()].filter(j => j.status === "queued").length,
    storage: fs.readdirSync(DIR).reduce((sum, f) => {
      try { return sum + fs.statSync(path.join(DIR, f)).size; }
      catch { return sum; }
    }, 0)
  });
});

app.get("/api/history", (req, res) => {
  res.json(readDB().history);
});

app.post("/api/info", async (req, res) => {
  const url = req.body?.url;
  if (!validUrl(url)) return res.status(400).json({ error: "Lien invalide." });

  try {
    const raw = await run([
      "--dump-single-json",
      "--skip-download",
      "--no-playlist",
      "--no-warnings",
      url
    ]);
    const d = JSON.parse(raw);

    res.json({
      title: d.title || "Sans titre",
      uploader: d.uploader || d.channel || "Source inconnue",
      duration: d.duration || 0,
      thumbnail: d.thumbnail || "",
      formats: (d.formats || [])
        .filter(f => f.height || (f.acodec && f.acodec !== "none"))
        .map(f => ({
          height: f.height || null,
          ext: f.ext || "",
          size: f.filesize || f.filesize_approx || null
        }))
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.post("/api/download", (req, res) => {
  const { url, format, title } = req.body || {};
  if (!validUrl(url)) return res.status(400).json({ error: "Lien invalide." });
  if (!formats[format]) return res.status(400).json({ error: "Format inconnu." });

  const pending = [...jobs.values()].filter(j =>
    ["queued", "running"].includes(j.status)
  ).length;

  if (pending >= 12) return res.status(429).json({ error: "File d'attente pleine." });

  const j = createJob(url, format, title);
  res.json(publicJob(j));
});

app.post("/api/playlist", async (req, res) => {
  const { url, format } = req.body || {};
  if (!validUrl(url)) return res.status(400).json({ error: "Lien invalide." });
  if (!formats[format]) return res.status(400).json({ error: "Format inconnu." });

  try {
    const raw = await run([
      "--flat-playlist",
      "--dump-single-json",
      "--no-warnings",
      url
    ]);
    const data = JSON.parse(raw);
    const entries = (data.entries || []).filter(x => x && x.url).slice(0, 20);

    if (!entries.length) return res.status(400).json({ error: "Aucun élément trouvé." });

    const pending = [...jobs.values()].filter(j =>
      ["queued", "running"].includes(j.status)
    ).length;

    if (pending + entries.length > 12) {
      return res.status(429).json({ error: "Pas assez de place dans la file." });
    }

    const created = entries.map(entry => {
      const itemUrl = entry.url.startsWith("http")
        ? entry.url
        : "https://www.youtube.com/watch?v=" + encodeURIComponent(entry.id || entry.url);
      if (!validUrl(itemUrl)) return null;
      return createJob(itemUrl, format, entry.title || "Élément de playlist");
    }).filter(Boolean);

    res.json({
      title: data.title || "Playlist",
      count: created.length,
      jobs: created.map(publicJob)
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.get("/api/jobs", (req, res) => {
  res.json([...jobs.values()].map(publicJob));
});

app.post("/api/jobs/:id/cancel", (req, res) => {
  const j = jobs.get(req.params.id);
  if (!j) return res.status(404).json({ error: "Tâche introuvable." });

  if (j.status === "queued") {
    j.status = "cancelled";
    const index = queue.indexOf(j.id);
    if (index >= 0) queue.splice(index, 1);
  } else if (j.status === "running" && j.process) {
    j.cancelled = true;
    j.process.kill("SIGTERM");
  }

  res.json({ success: true });
});

app.get("/api/jobs/:id", (req, res) => {
  const j = jobs.get(req.params.id);
  if (!j) return res.status(404).json({ error: "Introuvable." });
  res.json(publicJob(j));
});

function findFile(id) {
  if (!/^[a-f0-9-]{36}$/i.test(id)) return null;
  const j = jobs.get(id);
  if (j?.file && fs.existsSync(j.file)) return j.file;

  const name = fs.readdirSync(DIR).find(f => f.startsWith(id + "_"));
  return name ? path.join(DIR, name) : null;
}

app.get("/api/files/:id", (req, res) => {
  const file = findFile(req.params.id);
  if (!file) return res.status(404).send("Fichier indisponible.");
  res.download(file, path.basename(file));
});

app.get("/api/play/:id", (req, res) => {
  const file = findFile(req.params.id);
  if (!file || !/\.(mp3|m4a|wav|ogg|opus|aac|flac)$/i.test(file)) {
    return res.status(404).send("Audio indisponible.");
  }
  res.sendFile(file);
});

app.post("/api/metadata/:id", async (req, res) => {
  const file = findFile(req.params.id);
  if (!file) return res.status(404).json({ error: "Fichier introuvable." });

  const ext = path.extname(file).toLowerCase();
  if (![".mp3", ".m4a", ".flac", ".wav", ".ogg"].includes(ext)) {
    return res.status(400).json({ error: "Format audio non compatible." });
  }

  const title = String(req.body?.title || "").slice(0, 150);
  const artist = String(req.body?.artist || "").slice(0, 150);
  const album = String(req.body?.album || "").slice(0, 150);

  const temp = file + ".edit" + ext;
  const args = ["-y", "-i", file, "-map", "0", "-c", "copy"];

  if (title) args.push("-metadata", "title=" + title);
  if (artist) args.push("-metadata", "artist=" + artist);
  if (album) args.push("-metadata", "album=" + album);
  args.push(temp);

  const p = spawn("ffmpeg", args);
  let error = "";
  p.stderr.on("data", d => error += d.toString());

  p.on("error", e => {
    res.status(500).json({ error: e.message });
  });

  p.on("close", code => {
    if (code !== 0 || !fs.existsSync(temp)) {
      if (fs.existsSync(temp)) fs.unlinkSync(temp);
      return res.status(500).json({ error: error.slice(-700) || "Modification impossible." });
    }

    fs.renameSync(temp, file);
    res.json({ success: true, message: "Métadonnées mises à jour." });
  });
});

app.post("/api/cover/:id", upload.single("cover"), (req, res) => {
  if (req.file) fs.unlinkSync(req.file.path);
  res.status(501).json({
    error: "Ajout de pochettes personnalisé prévu dans une prochaine mise à jour."
  });
});

app.delete("/api/history/:id", (req, res) => {
  const id = req.params.id;
  const file = findFile(id);
  if (file) fs.unlinkSync(file);

  const db = readDB();
  db.history = db.history.filter(x => x.id !== id);
  writeDB(db);
  jobs.delete(id);
  res.json({ success: true });
});

app.delete("/api/history", (req, res) => {
  const db = readDB();
  for (const item of db.history) {
    const file = findFile(item.id);
    if (file) fs.unlinkSync(file);
    jobs.delete(item.id);
  }
  db.history = [];
  writeDB(db);
  res.json({ success: true });
});

app.get("/api/health", (req, res) => {
  res.json({ online: true, version: "3.0.0", running });
});

app.listen(PORT, "127.0.0.1", () => {
  console.log("");
  console.log("╔══════════════════════════════════╗");
  console.log("║     NOTUBE UNLIMITED V3          ║");
  console.log("║       ULTRA GLASS EDITION        ║");
  console.log("╚══════════════════════════════════╝");
  console.log("http://127.0.0.1:" + PORT);
  console.log("Maximum : " + MAX_RUNNING + " téléchargements simultanés");
});
