import json
import os
import random
import sqlite3
import time
from datetime import datetime
from pathlib import Path

import pika
import requests
from playwright.sync_api import sync_playwright

BASE_DIR = Path(__file__).resolve().parent
SCREENSHOT_DIR = BASE_DIR / "doubao_screenshots"
PROFILE = BASE_DIR / "edge_doubao_profile"
LOCK_DB = BASE_DIR / "_global_lock.db"

PLATFORM_NAME = "doubao"
LOCK_TIMEOUT = 43200
LOCK_POLL_INTERVAL = 10
LOCK_EXPIRE_SECONDS = 1800
HEARTBEAT_INTERVAL = 60

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5673))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "geo")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "geo123")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "geo.rpa.task.queue")

BACKEND_BASE_URL = os.getenv("BACKEND_BASE_URL", "http://localhost:8080")

URL = "https://www.doubao.com/chat?channel=xiazai"
PLACEHOLDER = "发消息或按住空格说话..."

SCREENSHOT_DIR.mkdir(exist_ok=True)

MESSAGES = r"""() => [...document.querySelectorAll('[data-message-id]')].map(m => {
  const bodySelectors=['.md-box-root','[class*="md-box-root"]','[class*="prose"]','[class*="markdown"]','[class*="answer"]','.ProseMirror','[data-message-body]'];
  let body=null; for(const s of bodySelectors){body=m.querySelector(s);if(body&&(body.innerText||'').trim())break}
  const cls=m.className||'';
  const isUser=!!m.querySelector('[class*="send-msg-bubble"],[class*="user-bubble"]')||cls.includes('justify-end')||cls.includes('items-end')||!!m.querySelector('[class*="bg-"][class*="primary"]');
  if(!body||isUser)return null;
  const clean=s=>(s||'').replace(/\r/g,'').trim();
  const stripAttrs=html=>(html||'').replace(/\s+(?:data-[\w-]+|style|class|id|role|tabindex|translate|contenteditable)="[^"]*"/g,' ').replace(/>\s+</g,'><').trim();
  const answerText=clean(body.innerText);

  const isBeforeBody=(el)=>el!==body&&!body.contains(el)&&!el.contains(body)&&(body.compareDocumentPosition(el)&Node.DOCUMENT_POSITION_FOLLOWING)===0;
  const simSame=(a,b)=>{const A=a.replace(/\s+/g,''),B=b.replace(/\s+/g,'');return A===B||(B.length>20&&A.includes(B))||(A.length>20&&B.includes(A))};

  const thinkingSelectors=[
    '[data-plugin-identifier*="block_type:10025"]',
    '[data-plugin-identifier*="search_query_result_block"]',
    'div.mb-8.text-sm.text-dbx-neutral-400',
    '[class*="text-sm"][class*="neutral"]',
    '[class*="thought"]',
    '[class*="thinking"]',
    'div[data-render-engine="node"]'
  ];
  let thinking='',thinkingText='';
  const thinkingNodes=[];
  for(const s of thinkingSelectors){
    for(const el of m.querySelectorAll(s)){
      if(el===body||body.contains(el)||el.contains(body))continue;
      if(!isBeforeBody(el))continue;
      if(el.querySelector('.md-box-root,[class*="md-box-root"]'))continue;
      if(thinkingNodes.some(n=>n.contains(el)||el.contains(n)))continue;
      const t=clean(el.innerText);
      if(simSame(t,answerText))continue;
      thinkingNodes.push(el);
    }
  }
  if(thinkingNodes.length){
    const sorted=thinkingNodes.sort((a,b)=>((a.compareDocumentPosition(b)&2)?1:-1));
    const htmls=[],txts=[];
    for(const el of sorted){
      const t=clean(el.innerText);
      if(!t||/^搜索\s*\d+\s*个关键词.*参考\s*\d+\s*篇资料$/.test(t)||/^思考(?:已完成|过程)?$/.test(t))continue;
      if(txts.some(x=>simSame(x,t)))continue;
      if(simSame(t,answerText))continue;
      txts.push(t);
      htmls.push(stripAttrs(el.outerHTML||el.innerHTML||''));
    }
    thinking=htmls.join('\n\n');
    thinkingText=txts.join('\n\n');
  }

  let parts=[], n=body;
  while(n&&n!==m){const p=n.parentElement;if(!p||p===m.parentElement)break;const a=[...p.children],i=a.findIndex(x=>x===body||x.contains(body));
    if(i>0&&(p.className||'').includes('flex-col')){parts=a.slice(0,i).filter(x=>clean(x.innerText));break} n=p}

  if(parts.length&&!thinking){
    const filt=parts.filter(x=>!x.querySelector('a[data-thinking-box-tool-call="true"],a[data-tool-call-item-id*="-result-"]')&&isBeforeBody(x)&&!x.contains(body)&&!body.contains(x));
    const txts=filt.map(x=>clean(x.innerText)).filter(t=>t&&!/^搜索\s*\d+\s*个关键词.*参考\s*\d+\s*篇资料$/.test(t)&&!/^思考(?:已完成|过程)?$/.test(t)&&!simSame(t,answerText));
    const htmls=[];
    for(const x of filt){const t=clean(x.innerText);if(txts.includes(t))htmls.push(stripAttrs(x.outerHTML||x.innerHTML||''))}
    if(txts.length){thinking=htmls.join('\n\n');thinkingText=txts.join('\n\n')}
  }

  const sources=[],seen=new Set(),refs=[...m.querySelectorAll('a[href]')].filter(a=>a.dataset.thinkingBoxToolCall==='true'||(a.dataset.toolCallItemId||'').includes('-result-'));
  for(const a of refs){const raw=(a.href||'').trim(),title=clean(a.innerText||a.textContent);if(!raw||!title)continue;let u;try{u=new URL(raw,location.href).href}catch(_){continue}
    if(!/^https?:/.test(u)||u.includes('doubao.com/chat')||seen.has(u))continue;seen.add(u);sources.push({title:title.replace(/^\s*\d+\.\s*/,''),url:u})}

  const sourcesCovered=new Set();
  for(const tn of thinkingNodes){for(const a of tn.querySelectorAll('a[href]')){const raw=(a.href||'').trim();if(raw)sourcesCovered.add(raw)}}
  const refsMissing=[...refs].filter(a=>{
    if(!isBeforeBody(a))return false;
    const u=(a.href||'').trim();
    return u&&!sourcesCovered.has(u);
  });
  const blueNodes=refsMissing.map(a=>clean(a.innerText||a.textContent)).filter(Boolean);
  if(blueNodes.length){
    const uniqBlue=[];
    for(const t of blueNodes)if(!uniqBlue.some(x=>simSame(x,t))&&!simSame(t,answerText))uniqBlue.push(t);
    if(uniqBlue.length&&!thinkingText.split(/\s+/).join('').includes(uniqBlue.join('').split(/\s+/).join(''))){
      const blueHtml='<div class="thinking-refs"><ul>'+uniqBlue.map(t=>`<li>${t.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;')}</li>`).join('')+'</ul></div>';
      thinking=[thinking,blueHtml].filter(Boolean).join('\n\n');
      thinkingText=[thinkingText,uniqBlue.join('\n')].filter(Boolean).join('\n\n');
    }
  }

  if(!thinking){let p=body.parentElement;while(p&&p!==m){const before=[...p.children].slice(0,[...p.children].findIndex(x=>x===body||x.contains(body)));
    const filt=before.filter(x=>!x.querySelector('a[data-thinking-box-tool-call="true"],a[data-tool-call-item-id*="-result-"]')&&!x.contains(body));
    const txts=filt.map(x=>clean(x.innerText)).filter(t=>t&&t!==answerText&&!simSame(t,answerText)&&!/^搜索\s*\d+\s*个关键词.*参考\s*\d+\s*篇资料$/.test(t));
    const htmls=[];
    for(const x of filt){const t=clean(x.innerText);if(txts.includes(t))htmls.push(stripAttrs(x.outerHTML||x.innerHTML||''))}
    if(txts.length){thinking=htmls.join('\n\n');thinkingText=txts.join('\n\n');break}p=p.parentElement}}

  const answerHtml=stripAttrs(body.outerHTML||body.innerHTML||'');

  return {id:m.dataset.messageId||'',answer:answerHtml,thinking,sources};
}).filter(Boolean)"""

EXPAND = r"""id => {
  const clean=s=>(s||'').replace(/\s+/g,' ').trim(), m=[...document.querySelectorAll('[data-message-id]')].find(x=>x.dataset.messageId===id);
  if(!m)return 0;
  const bodySelectors=['.md-box-root','[class*="md-box-root"]','[class*="prose"]','[class*="markdown"]','[class*="answer"]','.ProseMirror','[data-message-body]'];
  let body=null; for(const s of bodySelectors){body=m.querySelector(s);if(body)break}
  if(!body)return 0; let info=null,n=body;
  while(n&&n!==m){const p=n.parentElement;if(!p||p===m.parentElement)break;const a=[...p.children],i=a.findIndex(x=>x===body||x.contains(body));
    if(i>=0&&(p.className||'').includes('flex-col')){info={p,i};break}n=p}
  let count=0;
  const clickable=[...m.querySelectorAll('button,[role="button"],[class*="cursor-pointer"],div[class*="clickable"]')];
  const thought=clickable.find(el=>{const t=clean(el.innerText);return t.length<100&&/思考|深度思考/.test(t)});
  if(thought){thought.click();count++}
  else for(const el of clickable){const t=clean(el.innerText);if(t.length<100&&/^搜索\s*\d+\s*个关键词/.test(t)){el.click();count++;break}}
  if(count)return count;
  if(!info)return 0;
  const labels=/^搜索\s*\d+\s*个关键词|思考|深度思考|已完成|展开|查看/;
  for(const s of [...info.p.children].slice(0,info.i)){const label=[...s.querySelectorAll('*')].find(x=>labels.test(clean(x.innerText)));
    if(!label)continue;const button=label.closest('[class*="cursor-pointer"],button,[role="button"]')||label.parentElement;
    if(button&&clean(button.innerText).length<=clean(label.innerText).length+20){button.click();count++}}
  return count;
}"""


def log(msg):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}", flush=True)


def human_wait(a=1, b=3):
    time.sleep(random.randint(a, b))


def callback_backend(task_id, agent_name, question_content, thinking_content,
                     answer_content, source_info, image_url, status, error_msg=None):
    try:
        callback_url = BACKEND_BASE_URL + "/api/rpa/callback"
        payload = {
            "taskNo": str(task_id),
            "aiPlatform": str(agent_name),
            "questionText": str(question_content),
            "thinkingContent": str(thinking_content),
            "answerText": str(answer_content),
            "sourceInfo": str(source_info),
            "screenshotUrls": [image_url] if image_url else [],
            "status": status,
            "errorMsg": error_msg,
            "durationMs": 0
        }
        log(f"回调后端: {callback_url}")
        log(json.dumps(payload, ensure_ascii=False, indent=2))
        response = requests.post(
            callback_url,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=30
        )
        if response.status_code == 200:
            log("回调成功")
        else:
            log(f"回调失败: {response.text}")
    except Exception as e:
        log(f"回调异常: {e}")


def upload_screenshot(local_path, task_id):
    try:
        upload_url = BACKEND_BASE_URL + "/api/rpa/upload"
        log(f"上传截图: {local_path}")
        with open(local_path, "rb") as f:
            files = {"file": (os.path.basename(local_path), f, "image/png")}
            data = {"taskId": task_id}
            response = requests.post(upload_url, files=files, data=data, timeout=60)
        if response.status_code == 200:
            result_data = response.json()
            if result_data.get("code") == 200 or result_data.get("success") is True:
                return result_data.get("data") or result_data.get("url")
            elif "data" in result_data:
                return result_data.get("data")
        log(f"上传失败: {response.text}")
        return None
    except Exception as e:
        log(f"上传异常: {e}")
        return None


def messages(page):
    value = page.evaluate(MESSAGES)
    return value if isinstance(value, list) else []


def verify(page):
    try:
        text = page.locator("body").inner_text(timeout=2000).lower()
        return any(x in text for x in ("captcha", "安全验证", "请完成验证", "拖拽到这里"))
    except Exception:
        return False


def input_box(page):
    selectors = [
        f'div[contenteditable="true"]:has(p[data-placeholder="{PLACEHOLDER}"]):visible',
        f'div[contenteditable="true"][role="textbox"]:visible',
        f'div.tiptap.ProseMirror:visible',
        f'textarea[placeholder="{PLACEHOLDER}"]:visible',
    ]
    last_err = None
    for sel in selectors:
        try:
            box = page.locator(sel).last
            box.wait_for(state="visible", timeout=5000)
            return box
        except Exception as e:
            last_err = e
    raise last_err if last_err else RuntimeError("未找到输入框")


def ready(page):
    while True:
        if not verify(page):
            try:
                box = input_box(page)
                box.click(trial=True, timeout=3000)
                return box
            except Exception:
                pass
        input("请完成豆包登录/验证，确认输入框可用后按 Enter：")


def expand(page, message_id):
    try:
        clicked = page.evaluate(EXPAND, message_id)
    except Exception as e:
        log(f"展开思考失败：{e}")
        return
    if clicked:
        log("已展开思考区域")
        page.wait_for_timeout(1200)


def wait_answer(page, old_ids):
    end, last_id, last_text, stable = time.time() + 300, "", "", 0
    while time.time() < end:
        if verify(page):
            raise RuntimeError("出现验证页面")
        fresh = [m for m in messages(page) if m["id"] not in old_ids]
        if fresh:
            m, text = fresh[-1], fresh[-1]["answer"].strip()
            if m["id"] == last_id and text == last_text:
                stable += 1
            else:
                last_id, last_text, stable = m["id"], text, 0
            if len(text) >= 10 and stable >= 6:
                expand(page, m["id"])
                page.wait_for_timeout(800)
                return next((x for x in messages(page) if x["id"] == m["id"]), m)
        time.sleep(1)
    raise TimeoutError("等待豆包回答超时")


def ask(page, question):
    for attempt in range(2):
        page.goto(URL, wait_until="domcontentloaded", timeout=60000)
        time.sleep(random.uniform(2, 5))
        box = ready(page)
        old = {m["id"] for m in messages(page)}

        try:
            box.click(timeout=3000)
        except Exception:
            pass
        page.wait_for_timeout(300)

        is_textarea = False
        try:
            is_textarea = box.evaluate("el => el.tagName.toLowerCase()==='textarea'")
        except Exception:
            is_textarea = False

        if is_textarea:
            box.fill(question)
        else:
            box.evaluate(
                """(el, text) => {
                    el.innerHTML = '';
                    const p = document.createElement('p');
                    p.textContent = text;
                    el.appendChild(p);
                    el.dispatchEvent(new Event('input', {bubbles:true}));
                    el.dispatchEvent(new Event('change', {bubbles:true}));
                }""",
                question
            )
            try:
                box.press(" ", timeout=1000)
                box.press("Backspace", timeout=1000)
            except Exception:
                pass

        time.sleep(random.uniform(1, 2))

        sent = False
        send_selectors = [
            'button#flow-end-msg-send:visible',
            'button[data-dbx-name="button"][aria-label="发送"]:visible',
            'button[aria-label="发送"]:visible',
            '[aria-label="发送"][data-dbx-name]:visible',
            'button:has(svg.text-g-send-msg-btn-text):visible',
            '[id*="send"][aria-label*="发送"]:visible',
        ]
        try:
            box.press("Enter", timeout=3000)
            sent = True
        except Exception:
            pass
        if not sent:
            for s in send_selectors:
                try:
                    btn = page.locator(s).first
                    btn.wait_for(state="visible", timeout=1500)
                    btn.click(timeout=1500)
                    sent = True
                    break
                except Exception:
                    continue
        if not sent:
            try:
                js_click = page.evaluate("""() => {
                    const btns = document.querySelectorAll('button, [role="button"], [aria-label="发送"], [id*="send"]');
                    for (const b of btns) {
                        const t = (b.innerText || b.getAttribute('aria-label') || '').trim();
                        const svg = b.querySelector('svg.text-g-send-msg-btn-text') || b.querySelector('svg');
                        if (/发送|send/i.test(t) || (svg && (svg.getAttribute('aria-label') || '').includes('发送')) || b.id === 'flow-end-msg-send') {
                            b.click();
                            return true;
                        }
                    }
                    return false;
                }""")
                sent = bool(js_click)
            except Exception:
                pass

        if not sent:
            raise RuntimeError("无法发送问题，未找到发送按钮且Enter失败")

        log("问题已发送")
        try:
            return wait_answer(page, old)
        except RuntimeError as e:
            if attempt == 1:
                raise
            log(f"{e}，请完成验证后重试当前问题")
            ready(page)
            time.sleep(20)
    raise RuntimeError("回答失败")


def sources_text(items):
    result, seen = [], set()
    for item in items or []:
        title, url = str(item.get("title", "")).strip(), str(item.get("url", "")).strip()
        if title and url and url not in seen:
            seen.add(url)
            result.append(f"{len(result) + 1}. {title}\n网址：{url}")
    return "\n\n".join(result)


def safe_name(s):
    return "".join("_" if c in '<>:"/\\|?*' else c for c in " ".join(str(s).split()))[:80]


def shot(page, message_id, save_path):
    try:
        loc = page.locator(f'[data-message-id="{message_id}"]').last
        loc.wait_for(state="visible", timeout=10000)
        page.evaluate(
            """id => {
                document.getElementById('doubao-shot-clone')?.remove();
                const m=[...document.querySelectorAll('[data-message-id]')]
                    .find(x=>x.getAttribute('data-message-id')===id);
                if(!m)return;
                let answerRow=m.closest('.v_list_row');
                if(!answerRow){
                    let n=m;
                    while(n&&n.parentElement){
                        const p=n.parentElement;
                        const cls=(p.className||'').toString();
                        if(/(?:^|\s)(?:flex|v_list_row|message-row|chat-row)(?:\s|$)/.test(cls)||(p.dataset&&p.dataset.messageRow!==undefined)){
                            answerRow=p;break;
                        }
                        if(p.tagName==='MAIN'||p.id==='app'||p===document.body)break;
                        n=p;
                    }
                }
                if(!answerRow)answerRow=m;
                let questionRow=answerRow.previousElementSibling;
                const isRow=(el)=>(el&&((el.classList&&(el.classList.contains('v_list_row')||/\b(?:flex|message-row|chat-row)\b/.test(el.className.toString())))||el.querySelector&&el.querySelector('[data-message-id]')));
                while(questionRow&&!isRow(questionRow))
                    questionRow=questionRow.previousElementSibling;
                if(!questionRow){
                    const all=[...document.querySelectorAll('[data-message-id]')];
                    const idx=all.findIndex(x=>x.getAttribute('data-message-id')===id);
                    if(idx>0){
                        let prev=all[idx-1];
                        let prevRow=prev.closest('.v_list_row');
                        if(!prevRow){
                            let n=prev;
                            while(n&&n.parentElement){
                                const p=n.parentElement;
                                const cls=(p.className||'').toString();
                                if(/(?:^|\s)(?:flex|v_list_row|message-row|chat-row)(?:\s|$)/.test(cls)){prevRow=p;break}
                                if(p.tagName==='MAIN'||p.id==='app'||p===document.body)break;
                                n=p;
                            }
                        }
                        questionRow=prevRow||prev;
                    }
                }

                const w=Math.max(answerRow.getBoundingClientRect().width||600, 600);
                const box=document.createElement('div');
                box.id='doubao-shot-clone';
                box.style.cssText='position:absolute;left:0;top:0;z-index:2147483647;'+
                    'width:'+w+'px;background:white;padding:16px;';
                const style=document.createElement('style');
                style.textContent=`
                    #doubao-shot-clone, #doubao-shot-clone * {
                        max-height:none !important;
                    }
                    #doubao-shot-clone .v_list_row,
                    #doubao-shot-clone [class*="flex-col"] {
                        position:relative !important;
                        inset:auto !important;
                        top:auto !important;
                        left:auto !important;
                        transform:none !important;
                        height:auto !important;
                        min-height:0 !important;
                        width:100% !important;
                        overflow:visible !important;
                    }
                    #doubao-shot-clone [data-message-id],
                    #doubao-shot-clone [data-container-type="block-v2"] {
                        position:relative !important;
                        transform:none !important;
                        height:auto !important;
                        min-height:0 !important;
                        overflow:visible !important;
                    }
                    #doubao-shot-clone [class*="sticky"],
                    #doubao-shot-clone [class*="fixed"] {
                        position:relative !important;
                        inset:auto !important;
                    }
                    #doubao-shot-clone textarea,
                    #doubao-shot-clone [contenteditable="true"],
                    #doubao-shot-clone [data-foundation-type="receive-message-action-bar"] {
                        display:none !important;
                    }
                `;
                box.appendChild(style);
                if(questionRow)box.appendChild(questionRow.cloneNode(true));
                box.appendChild(answerRow.cloneNode(true));
                document.body.appendChild(box);
            }""",
            message_id,
        )
        page.wait_for_timeout(500)
        clone = page.locator("#doubao-shot-clone")
        clone.wait_for(state="visible", timeout=5000)
        clone.screenshot(path=str(save_path), animations="disabled")
    except Exception as e:
        log(f"克隆截图失败，退回整页截图：{e}")
        page.screenshot(path=str(save_path), full_page=True)
    finally:
        page.evaluate("() => document.getElementById('doubao-shot-clone')?.remove()")
    log(f"截图：{save_path}")


def _is_doubao_agent(name):
    normalized = str(name).lower().strip()
    return normalized in ("doubao", "豆包")


def init_lock_db():
    conn = sqlite3.connect(str(LOCK_DB))
    conn.execute("""
        CREATE TABLE IF NOT EXISTS global_lock (
            id INTEGER PRIMARY KEY CHECK(id=1),
            locked_by TEXT NOT NULL,
            locked_at REAL NOT NULL
        )
    """)
    conn.commit()
    conn.close()


def acquire_global_lock(platform_name):
    start = time.time()
    while time.time() - start < LOCK_TIMEOUT:
        try:
            conn = sqlite3.connect(str(LOCK_DB))
            try:
                conn.execute("BEGIN EXCLUSIVE")
                row = conn.execute(
                    "SELECT locked_by, locked_at FROM global_lock WHERE id=1"
                ).fetchone()
                if row:
                    holder, lock_time = row
                    conn.commit()
                    conn.close()
                    elapsed = time.time() - lock_time
                    if elapsed > LOCK_EXPIRE_SECONDS:
                        log(f"发现过期锁 (被 {holder} 持有 {elapsed:.0f}秒)，强制获取")
                        cleanup = sqlite3.connect(str(LOCK_DB))
                        cleanup.execute("DELETE FROM global_lock WHERE id=1")
                        cleanup.commit()
                        cleanup.close()
                        time.sleep(1)
                        continue
                    log(f"全局锁被 {holder} 持有 ({elapsed:.0f}秒)，等待 {LOCK_POLL_INTERVAL}秒...")
                    time.sleep(LOCK_POLL_INTERVAL)
                    continue
                conn.execute(
                    "INSERT INTO global_lock (id, locked_by, locked_at) VALUES (1, ?, ?)",
                    (platform_name, time.time())
                )
                conn.commit()
                conn.close()
                log(f"[{platform_name}] 获取全局锁成功")
                return True
            except Exception:
                try:
                    conn.rollback()
                    conn.close()
                except Exception:
                    pass
                time.sleep(LOCK_POLL_INTERVAL)
        except Exception as e:
            log(f"锁连接异常: {e}")
            time.sleep(LOCK_POLL_INTERVAL)
    log(f"[{platform_name}] 获取全局锁超时 ({LOCK_TIMEOUT}秒)")
    return False


def heartbeat_global_lock(platform_name):
    try:
        conn = sqlite3.connect(str(LOCK_DB))
        conn.execute("UPDATE global_lock SET locked_at=? WHERE id=1 AND locked_by=?",
                     (time.time(), platform_name))
        conn.commit()
        conn.close()
    except Exception:
        pass


def release_global_lock(platform_name):
    try:
        conn = sqlite3.connect(str(LOCK_DB))
        conn.execute("BEGIN EXCLUSIVE")
        conn.execute("DELETE FROM global_lock WHERE id=1 AND locked_by=?", (platform_name,))
        conn.commit()
        conn.close()
        log(f"[{platform_name}] 已释放全局锁")
    except Exception as e:
        log(f"释放全局锁异常: {e}")


def republish_messages(body_list):
    if not body_list:
        return
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        parameters = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            credentials=credentials,
            connection_attempts=3,
            retry_delay=5
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        for body in body_list:
            channel.basic_publish(
                exchange='',
                routing_key=RABBITMQ_QUEUE,
                body=body,
                properties=pika.BasicProperties(delivery_mode=2)
            )
            log("消息已重新发布到队列")
        connection.close()
    except Exception as e:
        log(f"重新发布消息失败: {e}")


def fetch_message():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        connection_attempts=3,
        retry_delay=5
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    method_frame, header_frame, body = channel.basic_get(queue=RABBITMQ_QUEUE, auto_ack=False)

    if not method_frame:
        connection.close()
        return None, None

    try:
        data = json.loads(body.decode("utf-8"))
        task_id = data.get("taskId")
        agent_list = data.get("agentList", [])
        result_id_map = data.get("resultIdMap", {})
        output_dir = data.get("outputDir", "")

        doubao_agents = [a for a in agent_list if _is_doubao_agent(a)]
        other_agents = [a for a in agent_list if not _is_doubao_agent(a)]

        if not doubao_agents:
            log(f"代理列表 {agent_list} 中没有 Doubao，交还队列给其他脚本")
            channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
            connection.close()
            return None, None

        republish_list = []
        if other_agents:
            other_data = dict(data)
            other_data["agentList"] = other_agents
            new_body = json.dumps(other_data, ensure_ascii=False).encode("utf-8")
            republish_list.append(new_body)
            log(f"将非 Doubao 代理 {other_agents} 拆出，处理完后重新发布")

        channel.basic_ack(delivery_tag=method_frame.delivery_tag)
        connection.close()

        question_list = []
        for q in data.get("questionList", []):
            if isinstance(q, dict):
                question_list.append(q.get("content", ""))
            else:
                question_list.append(str(q))

        return ({
            "taskId": task_id,
            "agentList": doubao_agents,
            "questionList": question_list,
            "resultIdMap": result_id_map,
            "outputDir": output_dir
        }, republish_list)

    except Exception as e:
        log(f"解析消息失败: {e}")
        channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
        connection.close()
        raise


def process_question(page, task_id, agent_name, question, output_dir, result_id_map, index, total):
    log(f"[{index}/{total}] 处理问题: {question[:50]}...")
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    os.makedirs(output_dir, exist_ok=True)

    screenshot_file = os.path.join(output_dir, f"{task_id}_{agent_name}_{timestamp}_{index}.png")

    thinking = ""
    answer = ""
    sources = []
    image_url = None

    try:
        result = ask(page, question)
        answer = result["answer"].strip()
        thinking = result["thinking"].strip()
        sources = result.get("sources") or []
        source_pairs = [[s.get("title", ""), s.get("url", "")] for s in sources]
        source_info = json.dumps(source_pairs, ensure_ascii=False) if source_pairs else ""

        shot(page, result["id"], screenshot_file)

        image_url = upload_screenshot(screenshot_file, task_id)
        if not image_url:
            log("截图上传失败，使用本地路径回调")
            image_url = screenshot_file

        callback_backend(
            task_id=task_id,
            agent_name=agent_name,
            question_content=question,
            thinking_content=thinking,
            answer_content=answer,
            source_info=source_info,
            image_url=image_url,
            status="SUCCESS",
            error_msg=None
        )

        log(f"[{index}/{total}] 问题处理完成")

    except Exception as e:
        log(f"[{index}/{total}] 问题处理失败: {e}")
        source_info = json.dumps(sources, ensure_ascii=False) if sources else ""
        callback_backend(
            task_id=task_id,
            agent_name=agent_name,
            question_content=question,
            thinking_content=thinking,
            answer_content=answer,
            source_info=source_info,
            image_url=image_url,
            status="FAILED",
            error_msg=str(e)
        )


def main():
    log("启动 RabbitMQ 消费者 (豆包)")
    log(f"服务器: {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    log(f"队列: {RABBITMQ_QUEUE}")
    log(f"后端: {BACKEND_BASE_URL}")

    init_lock_db()
    log("全局锁数据库已初始化")

    log("打开浏览器...")
    with sync_playwright() as p:
        browser = p.chromium.launch_persistent_context(
            user_data_dir=str(PROFILE),
            channel="msedge",
            headless=False,
            no_viewport=True,
            args=[
                "--start-maximized",
                "--disable-blink-features=AutomationControlled",
                "--no-sandbox",
                "--disable-setuid-sandbox"
            ]
        )

        page = browser.pages[0] if browser.pages else browser.new_page()

        page.goto(URL, wait_until="domcontentloaded")
        log("豆包已打开")

        ready(page)
        log("已登录")

        log("开始监听 RabbitMQ 队列...")
        while True:
            task = None
            republish_list = []
            try:
                if not acquire_global_lock(PLATFORM_NAME):
                    log("获取全局锁超时，10秒后重试...")
                    time.sleep(5)
                    continue

                try:
                    task, republish_list = fetch_message()
                except Exception as e:
                    log(f"获取消息异常: {e}")
                    release_global_lock(PLATFORM_NAME)
                    time.sleep(3)
                    continue

                if not task:
                    release_global_lock(PLATFORM_NAME)
                    log("队列暂无匹配消息，10秒后重试...")
                    time.sleep(3)
                    continue

                task_id = task["taskId"]
                agent_list = task["agentList"]
                question_list = task["questionList"]
                result_id_map = task["resultIdMap"]
                output_dir = task["outputDir"]

                log(f"收到任务: taskId={task_id}, 问题数={len(question_list)}, 代理数={len(agent_list)}")

                if not question_list:
                    log("问题列表为空，跳过")
                    republish_messages(republish_list)
                    release_global_lock(PLATFORM_NAME)
                    time.sleep(2)
                    continue

                try:
                    agent_name = agent_list[0] if agent_list else "doubao"
                    last_heartbeat = 0

                    for idx, question in enumerate(question_list, start=1):
                        if not question:
                            log(f"问题 {idx} 为空，跳过")
                            continue

                        heartbeat_global_lock(PLATFORM_NAME)
                        last_heartbeat = time.time()

                        process_question(
                            page=page,
                            task_id=task_id,
                            agent_name=agent_name,
                            question=question,
                            output_dir=output_dir or str(SCREENSHOT_DIR),
                            result_id_map=result_id_map,
                            index=idx,
                            total=len(question_list)
                        )

                        wait_time = random.randint(5,10)
                        log(f"等待{wait_time}秒后处理下一条...")
                        deadline = time.time() + wait_time
                        while time.time() < deadline:
                            time.sleep(1)
                            if time.time() - last_heartbeat >= HEARTBEAT_INTERVAL:
                                heartbeat_global_lock(PLATFORM_NAME)
                                last_heartbeat = time.time()

                    log(f"任务 {task_id} 处理完成")

                finally:
                    release_global_lock(PLATFORM_NAME)

                republish_messages(republish_list)
                if republish_list:
                    log("已将非豆包代理消息重新发布到队列")
                log("等待10秒后继续监听...")
                # time.sleep(10)

            except pika.exceptions.AMQPConnectionError as e:
                log(f"RabbitMQ 连接错误: {e}, 5秒后重连...")
                time.sleep(3)
            except Exception as e:
                log(f"主循环异常: {e}, 10秒后重试...")
                try:
                    release_global_lock(PLATFORM_NAME)
                except Exception:
                    pass
                time.sleep(3)


if __name__ == "__main__":
    main()