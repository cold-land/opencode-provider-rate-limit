# opencode-provider-rate-limit

## English

This plugin was written by AI. The author doesn't know TypeScript.

It works like a firewall: a firewall stops outsiders from connecting to your machine, this one stops OpenCode from hammering your API providers. It refuses or lets requests through by the rules you write — requests per minute, max concurrency — and whatever exceeds the limit waits in line, instead of making OpenCode retry until the task dies.

The author only tested it on an NVIDIA free account (40 RPM) and had no problems.

**Install:** throw this plugin's directory (or its GitHub page) at your AI and let it install it per the method in this README.

**Developer guide:** [DEVELOPING.md](./DEVELOPING.md)

## 简体中文

这个插件是 AI 写的，作者不懂 TypeScript。

它的工作方式类似防火墙——防火墙防止外部随便连接本机，这个插件防止 OpenCode 随便连接 API 供应商。它按你写的规则拒绝和放行：每分钟请求数、最大并发数，超限就排队等着，而不是让 OpenCode 一直重试，直到任务断掉。

作者只用 NVIDIA 的免费账号（40 RPM）测试过，没什么问题。

**安装方法：** 把这个插件的目录（或者这个 GitHub 页面）丢给 AI，让它照 README 里的方法安装。

**开发文档：** [DEVELOPING.md](./DEVELOPING.md)

## For AI

```
D:o=opencode-provider-rate-limit,h=~/.config/opencode/,j=h+opencode.json,f=h+o+".json",l=h+o+".log",w=h+"plugins/",p=plugins[],q=queueTimeoutMs,n=providerID,t=rules[];;I:j,p+=["o"],npm:no→p+=["<abs>/o"],auto=w+o+"/",p-only,options:deprecated→f,restart-after-change;;H:desktop:ok|cli@opencode/cli:2.x:ok|cli opencode-ai:1.x:NO(db-schema);;O:(user-lang,plain-words)?ask prov+rpm/conc,unknown→0(∞),never-invent-quota,f?→edit(only-what-asked):write-full,explain-cfg+params,tell-restart,tell-U;;C:f,OPENCODE_CONFIG_DIR>XDG_CONFIG_HOME>~/.config,win:C:\Users\<u>\.config\opencode\,create-if-missing(default=nvidia-only),never-overwrite,no-hotreload,q:int>0=240000,t:[Rule],t.count<=1,dup-n→first+WARN,Rule={providerID:str!,enabled:0|1=1,requestsPerMinute:int>=0=0(∞,60s-roll),maxConcurrent:int>=0=0(∞,inflight),concurrencyScope:"root-session"|"provider"="provider",includeSubagents:bool=true};;B:over→queue(FIFO,noerr),wait>q→err,enabled=0→bypass(queue→now,in-flight-keeps),scope=root-session→pool/root-sess(subagents-share iff includeSubagents),scope=provider→pool/process,rpm=60s-roll,provs-isolated(rpm|pool|lease),strictest-wins/process,relax→restart;;F:json≠obj|t≠arr→file-dead→default+WARN,rule.bad-field→drop-rule+WARN(rest-live),unknown-field→ignore+WARN(name),bad-q→240000+WARN,∄crash;;L:l,rot→.log.1@1MB,holds(active|issues|waits>1s|429),desktop:stdout-lost→file-only,oc-log=~/.local/share/opencode/log/opencode.log,cli:opencode--print-logs;;U:remove-p-entry,restart,auto→rm-r(w+o+"/"),f+l stay(rm-on-request-only);;X:per-process-only,no-cross-proc,other-client-unaffected
```

MIT
