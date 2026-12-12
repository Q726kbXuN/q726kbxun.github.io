/* Shared helpers for nyt_clues.html and nyt_answers.html
   The data files are made by nyt_lookup.py, see it for a description of the
   segments the data is split into */

const DATA_DIR = "nyt_lookup_data/";
const DAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const SECTIONS = ["A", "D", "?"];

const datCache = new Map();

/* Fetch one of the .dat files, which are gzip streams, and return its text.
   If the server already decompressed it, use it as-is */
function loadText(name, fetchOpts = {}) {
    if (!datCache.has(name)) {
        const job = (async () => {
            const resp = await fetch(DATA_DIR + name, fetchOpts);
            if (!resp.ok) {
                throw new Error(`${name}: HTTP ${resp.status}`);
            }
            const buf = new Uint8Array(await resp.arrayBuffer());
            if (buf.length >= 2 && buf[0] == 0x1f && buf[1] == 0x8b) {
                const stream = new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip"));
                return await new Response(stream).text();
            }
            return new TextDecoder().decode(buf);
        })();
        job.catch(() => datCache.delete(name));
        datCache.set(name, job);
    }
    return datCache.get(name);
}

async function loadJSON(name, fetchOpts = {}) {
    return JSON.parse(await loadText(name, fetchOpts));
}

function splitLines(val) {
    return val.length == 0 ? [] : val.split("\n");
}

/* One date range of the data.  Frozen segments keep each part in its own file,
   the open segment has everything inline in latest.dat */
class Segment {
    constructor(info, inline, puzzleOffset) {
        this.info = info;
        this.inline = inline;
        this.puzzleOffset = puzzleOffset;
        this.answerList = null;
        this.answerShards = null;
    }

    async part(kind, index = null) {
        if (this.inline !== null) {
            return index === null ? this.inline[kind] : this.inline[kind][index];
        }
        let name = "s" + String(this.info.id).padStart(2, "0") + "_" + kind;
        if (index !== null) {
            name += "_" + String(index).padStart(kind == "text" ? 2 : 3, "0");
        }
        /* The stamp changes if the data is rebuilt, so stale copies aren't used */
        name += ".dat?v=" + this.info.stamp;
        /* Clue text files are plain text, the rest are JSON */
        return kind == "text" ? await loadText(name) : await loadJSON(name);
    }

    async loadAnswers() {
        if (this.answerList === null) {
            const raw = await this.part("answers");
            this.answerList = splitLines(raw.answers);
            this.answerCounts = raw.counts;
            this.answerCountsShortz = raw.countsShortz;
            this.answerShards = raw.shards;
        }
    }

    /* All the [clue, code, code, ...] groups for one answer in this segment */
    async answerGroups(localId) {
        await this.loadAnswers();
        const shards = this.answerShards;
        let lo = 0, hi = shards.length - 1;
        while (lo < hi) {
            const mid = (lo + hi + 1) >> 1;
            if (shards[mid] <= localId) { lo = mid; } else { hi = mid - 1; }
        }
        const shard = await this.part("ans", lo);
        return shard[localId - shards[lo]];
    }

    /* Undo the packing done by occ_code() in nyt_lookup.py */
    decodeOcc(code) {
        const section = code % 4;
        code = Math.floor(code / 4);
        return {
            puzzle: this.puzzleOffset + Math.floor(code / 512),
            num: code % 512,
            section: SECTIONS[section],
        };
    }
}

let meta = null;
let segments = null;
let puzzles = null;
let answerData = null;

async function loadMeta() {
    if (meta === null) {
        /* latest.dat changes as puzzles are added, so always check for a new copy */
        const latest = await loadJSON("latest.dat", {cache: "no-cache"});
        segments = [];
        let offset = 0;
        for (const info of latest.frozen) {
            segments.push(new Segment(info, null, offset));
            offset += info.puzzles;
        }
        segments.push(new Segment(latest.open.info, latest.open, offset));
        offset += latest.open.info.puzzles;

        const withData = segments.filter(x => x.info.puzzles > 0);
        meta = {
            created: latest.created,
            shortzStart: latest.shortzStart,
            puzzles: offset,
            clueRows: segments.reduce((total, x) => total + x.info.clueRows, 0),
            firstDate: withData[0].info.firstDate,
            lastDate: withData[withData.length - 1].info.lastDate,
        };
    }
    return meta;
}

async function loadPuzzles() {
    if (puzzles === null) {
        await loadMeta();
        const parts = await Promise.all(segments.map(seg => seg.part("puzzles")));
        const ret = [];
        for (const raw of parts) {
            const surnames = raw.people.map(x => x.split(" ").slice(-1)[0]);
            raw.dates.forEach((date, i) => {
                const [y, m, d] = date.split("-").map(x => parseInt(x));
                const dow = (new Date(Date.UTC(y, m - 1, d)).getUTCDay() + 6) % 7;
                ret.push({
                    date: date,
                    dow: dow,
                    pretty: `${DAY_NAMES[dow]} ${MONTH_NAMES[m - 1]} ${d}, ${y}`,
                    author: raw.people[raw.authors[i]],
                    editor: raw.people[raw.editors[i]],
                    editorShort: surnames[raw.editors[i]],
                });
            });
        }
        puzzles = ret;
    }
    return puzzles;
}

/* Merge the answers from every segment into one sorted list.  locs[id] lists
   the [segment, localId] pairs where each answer can be found */
async function loadAnswers() {
    if (answerData === null) {
        await loadMeta();
        await Promise.all(segments.map(seg => seg.loadAnswers()));
        const merged = new Map();
        segments.forEach((seg, segIndex) => {
            seg.answerList.forEach((answer, localId) => {
                let cur = merged.get(answer);
                if (cur === undefined) {
                    cur = {count: 0, countShortz: 0, locs: []};
                    merged.set(answer, cur);
                }
                cur.count += seg.answerCounts[localId];
                cur.countShortz += seg.answerCountsShortz[localId];
                cur.locs.push([segIndex, localId]);
            });
        });
        const answers = [...merged.keys()].sort();
        answerData = {
            answers: answers,
            counts: answers.map(x => merged.get(x).count),
            countsShortz: answers.map(x => merged.get(x).countShortz),
            locs: answers.map(x => merged.get(x).locs),
        };
    }
    return answerData;
}

function isShortzEra(puzzleId) {
    return puzzles[puzzleId].date >= meta.shortzStart;
}

/* Sort rows that have a "puzzle" member: newest first, or by day of week */
function sortRows(rows, byDayOfWeek) {
    rows.sort((a, b) => {
        const pa = puzzles[a.puzzle], pb = puzzles[b.puzzle];
        if (byDayOfWeek && pa.dow != pb.dow) {
            return pa.dow - pb.dow;
        }
        if (pa.date != pb.date) {
            return pa.date < pb.date ? 1 : -1;
        }
        if (a.section != b.section) {
            return a.section < b.section ? -1 : 1;
        }
        return a.num - b.num;
    });
}

function escapeHtml(val) {
    return String(val)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
}

function withCommas(value) {
    return value.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
}

function plural(count, word) {
    return withCommas(count) + " " + word + (count == 1 ? "" : "s");
}

/* Options are kept in the URL hash, like #q=Cut+down&m=word */
function readHash() {
    return new URLSearchParams(window.location.hash.substring(1));
}

function writeHash(params) {
    const val = "#" + params.toString();
    if (val != window.location.hash && !(val == "#" && window.location.hash == "")) {
        history.pushState(null, "", val);
    }
}

function getRadio(name) {
    const elem = document.querySelector(`input[name="${name}"]:checked`);
    return elem ? elem.value : null;
}

function setRadio(name, value) {
    const elem = document.querySelector(`input[name="${name}"][value="${value}"]`);
    if (elem) {
        elem.checked = true;
    }
}

/* Remember the state of the option widgets between visits */
function saveSettings(key, ids) {
    const vals = {};
    for (const id of ids) {
        const elem = document.getElementById(id);
        vals[id] = (elem.type == "checkbox" || elem.type == "radio") ? elem.checked : elem.value;
    }
    try {
        localStorage.setItem(key, JSON.stringify(vals));
    } catch (e) {
        /* Ignore, private browsing and the like */
    }
}

function restoreSettings(key, ids) {
    let vals = {};
    try {
        vals = JSON.parse(localStorage.getItem(key) || "{}");
    } catch (e) {
        vals = {};
    }
    for (const id of ids) {
        if (id in vals) {
            const elem = document.getElementById(id);
            if (elem.type == "checkbox" || elem.type == "radio") {
                elem.checked = vals[id];
            } else {
                elem.value = vals[id];
            }
        }
    }
}

function setStatus(text) {
    document.getElementById("status").innerText = text;
}

async function showStats() {
    await loadMeta();
    document.getElementById("stats").innerText =
        `Created ${meta.created} with ${withCommas(meta.puzzles)} puzzles ` +
        `(${meta.firstDate} to ${meta.lastDate}), ${withCommas(meta.clueRows)} clues`;
}
