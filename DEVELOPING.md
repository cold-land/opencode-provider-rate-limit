# opencode-provider-rate-limit · DEV

This file is written for AI. It explains how the plugin works, how to change it, and what every file does. If this file disagrees with the code, the code wins.

这份文件是给 AI 看的，讲这个插件是怎么工作的、怎么改、每个文件都是做什么的。这份文件与代码不一致的时候，以代码为准。

```
FILE
src/index.ts=plugin-entry(hooks,root-session-resolve,session-events,startup-log)
src/coordinator.ts=core(per-provider:admission,rpm-window,concurrency-pools,leases,in-flight-tracking)
src/limiter.ts=primitives(rolling-window,concurrency-counter;clock-injectable)
src/shared.ts=process-registry(globalThis-symbol;1-coordinator-per-provider;shared-by-all-plugin-instances)
src/options.ts=types+parser(what-is-valid,what-is-a-warning,what-is-fatal)
src/config.ts=find/create/load-config;holds-BUILTIN_CONFIG
src/log.ts=console+file;rotate@1MB
src/constants.ts=every-tunable-and-string
test/=options|config|limiter|coordinator|shared|session-resolver|plugin|e2e(134-cases,8-files)
ship=ts-source,no-bundle,no-build-step;opencode-loads-src/index.ts-directly

FLOW
http.request-hook(scoped-providerID)→if(!enabled){noteUntrackedRequest;return}→if(already-tracked)return(retry-must-not-be-limited-twice)→markRequest(header:x-opencode-provider-rate-limit-id=uuid;body-untouched;immutable-headers→new-Request)→queue-timer(QueueTimeoutError@queueTimeoutMs)→coordinator.acquire→lease→opencode-sends-request(plugin-not-in-path)
http.response-hook→429=warn→wrap-body(release-on:end|fail|cancel|empty(204|205|304))
retry-hook→early-release-maybe;admission-error→decision{retry:false}

MODEL
coordinator=1-per-provider;rpm-window|pool|leases=provider-isolated
rpm=SlidingWindowLimiter(rolling-60s,not-minute-reset,FIFO);acquire→reservation{isValid,commit,release};commit=timestamp→now(counts-when-sent);setLimit→version↑(old-reservation-invalid)
conc=ConcurrencyLimiter;acquire→lease{release(idempotent)};reserve=now(no-wait;used-by-bypass);isOverLimit=active>limit
grouping=SessionKeyResolver(walk-parentID-chain→root;cached(bounded);retry 100ms→1000ms;cycle→admission-error;grouping-off→session-is-own-key+cache-dropped)
scope=provider→1-pool/process;root-session→1-pool/root-session(subagents-share-unless-includeSubagents=false)
admission=acquire:reject-if(closed|registration-disposed|already-tracked|dup-requestID)→loop{concurrency-slot→rpm-reservation→compare-limitsVersion→beforeFinalAdmission→commit-rpm→check-active<=maxConcurrent}until-fits;all-waits-abortable;abort→release-everything
lease=release-when(body-end|body-fail|body-cancel|no-body|204|205|304|timeout);timeout=10min,re-armed-per-chunk(slow-but-healthy-stream-keeps-slot)
bypass=enabled=0→abort-pending-waits(RuleDisabledError)→acquire-catches→bypass-lease→pass(unlimited);already-admitted-keeps-slot-until-response-end
shared=globalThis[Symbol.for("opencode.provider-rate-limit.shared-registry.v1")];1-coordinator-per-provider;strictest-limits-win(0=∞→stricter-of(0,38)=38);first-committed-includeSubagents|concurrencyScope-win-process-wide(later=flagged+logged);provider-stays-enabled-while-any-live-registration-wants-it;dispose→5min-grace,replacement-at-same-scopeKey-inherits-queued-work;scopeKey=projectID+"\0"+directory(=same-location)

CONFIG
file=~/.config/opencode/opencode-provider-rate-limit.json;OPENCODE_CONFIG_DIR>XDG_CONFIG_HOME>~/.config;win=C:\Users\<u>\.config\opencode\;create-on-first-run(exclusive-write→never-overwrite);default=BUILTIN_CONFIG(src/config.ts):nvidia-enabled=1,rpm=38,conc=8,scope=root-session,includeSubagents=true
tolerance=file-fatal(not-json|root-not-object|rules-not-array)→builtin-default+log;rule-bad-value→drop-that-rule-only(rest-live);dup-providerID→first-wins(later-dropped+log);unknown-field→ignored+log(name);bad-queueTimeoutMs→240000+log
rule={providerID:str!,enabled:0|1=1,requestsPerMinute:int>=0=0(∞),maxConcurrent:int>=0=0(∞),concurrencyScope:"root-session"|"provider"="provider",includeSubagents:bool=true}
top={queueTimeoutMs:int=240000};max=default=240000(4min-ceiling)

LOG
file=~/.config/opencode/opencode-provider-rate-limit.log;rotate→.log.1@1MB;unwritable-file≠fatal;writes-console+file
startup=config-used,issues,instance-conflicts,active:<provider>-per-rule;runtime=waited>1s,http-429
desktop=server-stdout-discarded→file=only-reliable-channel

INVARIANTS
!never-throw-into-opencode;every-failure-path→log+degrade(host-breaking-plugin-is-worse-than-no-plugin)
!only-BUILTIN_CONFIG-carries-numbers;no-other-provider-quota-in-src;new-providers→user-cfg+example-file
!ctx.options=deprecated;opencode.json-only-lists-plugins;rules→cfg-file;warn-when-seen
!one-broken-rule≠broken-file;parser(options.ts)+loader(config.ts)=two-places;keep-both
!providers-isolated;busy-nvidia-must-not-slow-down-zhipu
!never-guess;releaseFailedAttempt-only-when-exactly-one-match-and-nothing-ambiguous;else-keep-slot-and-let-timeout-handle-it
!never-touch-request-body;header-only
!full-restart-after-src-edit;ESM-hotreload-broken→half-loaded-plugin

EDGES
?per-process-only;two-opencode-processes|other-clients-same-key=uncorrelated
?early-release-only-for-primary|compaction+unambiguous-match;title|generate→wait-10min-lease-timeout
?websocket-transport→conservative,no-early-release
?opencode-headerTimeout<queueTimeoutMs→may-timeout-under-the-plugin
?queue-cap=10000-pending→admission-fails-beyond-that

TESTS
req=bun>=1.4,ts>=5.9,node>=20;cmd=bun install,bun test,bun run typecheck,bun check --no-script;count=134-cases/8-files
unit=limiter+coordinator-with-fake-clock(clock-option;no-real-waiting)
e2e=test/e2e.test.ts→local-http-server-as-fake-provider+real-http+plugin-hooks(proves:queues|pools-isolated|disabled-passes|429-logged)
plugin.test.ts=fake-opencode-context;shared.test.ts=second-instance-in-same-process
ci=.github/workflows/ci.yml(same-three-commands-on-every-push)
new-test=next-to-the-module;name=sentence-stating-the-behaviour;one-behaviour-per-case

TASKS
add-cfg-field→options.ts(type+RULE_FIELDS|CONFIG_FIELDS+field(default,ok))→options.test.ts→example-file+README-spec
change-default→BUILTIN_CONFIG(src/config.ts);only-used-when-file-missing|unusable
change-event-cancels→EVENT_CANCELS(src/index.ts)(kinds,before-event,error)
new-transport→loadProviderTransports(src/index.ts);non-http→conservative
queue-deadline→queueTimeoutMs(cfg);default+max=src/constants.ts

BUILD
no-build-step;artifact=the-npm-package-itself;cmd=npm pack,tar -xzf <tgz> -C <dist> --strip-components=1
dist=plugins/opencode-provider-rate-limit-dist/(outside-the-source-repo)
after-src-change→rebuild-dist+full-restart-opencode(else-desktop-keeps-old-code)
npm publish→prepublishOnly=typecheck+test

WORKFLOW
read-this→read-the-whole-codebase(not-a-selection)→say-the-change-in-plain-language→change+add-tests→look-at-one-thing:tests-green?
author-does-not-read-typescript;tests-are-the-review
doc-wrong→code-wins;fix-the-doc-in-the-same-change
```
