import {DownloadSimple} from '@phosphor-icons/react';
import {useEffect,useRef,useState} from 'react';
import {ConversationImport} from './ConversationImport.jsx';
import {pipelineReceipt,summarizeFile} from '../utils/importProgress.js';
import {instanceSettings} from '../storage/instanceStore.js';
import {PendingMaterials,displayPipelineReason} from './PendingMaterials.jsx';

import {useVisiblePolling} from '../hooks/useVisiblePolling.js';

function progressMessage(report) {
  if(report.stage==='done')return '已完成整理。';
  if(report.stage==='empty')return '目前没有已进入整理的原话。';
  if(report.stage==='blocked')return '部分材料正在等待处理，暂不估算剩余时间。';
  const stage=report.stage==='routing'?'归线':'结算';
  if(report.eta_reliable)return `${stage}阶段预计还需约 ${report.eta_human}（按近期速度估算，不含后续阶段）。`;
  if(report.eta_reason==='stalled')return `${stage}阶段近期没有进展，暂不估算剩余时间。`;
  if(report.eta_reason==='paused_or_throttled')return `${stage}阶段近期没有新的处理记录，暂不估算剩余时间。`;
  return `${stage}阶段近期样本不足，暂不估算剩余时间。`;
}

export function PipelineSettings({onOpenSummary,active=true}) {
  const [task,setTask]=useState(null),[output,setOutput]=useState(''),[status,setStatus]=useState(''),[busy,setBusy]=useState(false);
  const [restoreError,setRestoreError]=useState(''),[restoreReceipt,setRestoreReceipt]=useState('');
  const [work,setWork]=useState(null);
  const [progressReport,setProgressReport]=useState(null),[progressBusy,setProgressBusy]=useState(false);
  const [limits,setLimits]=useState(null);
  const mounted=useRef(true),rebuildDialog=useRef(null),restoreDialog=useRef(null);
  const acceptedVersion=useRef(0);
  const confirmedSkippedBatches=useRef(new Set());
  const [rebuildTarget,setRebuildTarget]=useState('');
  const recoveryDialog=useRef(null);
  const [recovery,setRecovery]=useState(null),[recoveryLimit,setRecoveryLimit]=useState('');
  const running=['queued','running'].includes(work?.status);
  const automatic=limits?.auto_enabled===true&&work?.execution_mode!=='agent';
  const holds=work?.blocked_scopes||[];
  const explanations=work?.pending_materials?.filter(item=>item.status==='open'&&item.settlement)||[];
  const explanation=explanations.find(item=>item.batch_id===work?.result?.batch_id)||explanations[0];
  const repairHold=holds.find(item=>item.hold_status==='needs_repair');
  const needsRepair=work?.status==='needs_repair'||work?.result?.status==='needs_repair'||Boolean(repairHold);
  const repairInfo=repairHold||(work?.result?.status==='needs_repair'?work.result:work);
  const runtimeContractRepair=needsRepair&&repairInfo?.repair_kind==='runtime_contract';
  const failure=work?.error||(needsRepair?work?.result?.reason:'');
  const candidateOverflows=work?.result?.candidate_overflow_deferrals||[];
  const curatorOmissions=work?.result?.curator_omission_deferrals||[];
  const failedBatch=['failed','interrupted'].includes(work?.status)&&work.batch_id&&!holds.some(item=>item.batch_id===work.batch_id)?work.batch_id:null;
  const roleNames={track_router:'归线',event_curator:'切分',event_writer:'Event 写作'};
  const autoMessage=limits?.auto_enabled===false?'自动整理已暂停，仍可手动启动一次整理。'
    :work?.status==='queued'?'后台整理已排队，等待执行。'
    :running?'自动整理正在后台运行。'
    :work?.status==='awaiting_agent'?'当前等待 Agent 领取任务。'
    :work?.unassigned_roles?.length===3?'自动整理已开启，但三个阶段都未配置模型，自动模型任务不会启动；请到“自动摘要管理”选择阶段模型，或切换 Agent 模式并让 Agent 领取任务。'
    :work?.unassigned_roles?.length?`自动整理已开启，但${work.unassigned_roles.map(role=>roleNames[role]||role).join('、')}未配置模型；运行到这些阶段会等待 Agent。请到“自动摘要管理”选择阶段模型。`
    :work?.execution_mode==='agent'?'自动整理已开启，当前为 Agent 模式；点击“继续”可创建任务，等待 Agent 领取。'
    :work?.status==='paused'?'本次整理已暂停。'
    :work?.status==='failed'||needsRepair||holds.length?'后台会自动接续未完成的批次。其他独立材料照常整理。'
    :work?.pending_materials?.some(item=>['open','running'].includes(item.status))?'自动整理已开启，未完成的材料和已保存的进度都在下方。'
    :work?.stage==='settled_today'?'今天的自动检查已完成；新原话会在下一轮检查。'
    :'自动整理已开启；后台在每天 03:00 后检查新原话。要立即运行可点击“继续整理”。';
  const stages={archived_only:'已结束整理，原话保留',skipped_batch:'已跳过本批，原话保留',paused:'本批已暂停',idle:'尚未开始',queued:'等待后台处理',starting:'正在准备',track_router:'归线',event_curator:'切分整理',event_writer:'Event 写作',awaiting_agent:'等待 Agent',processed:'本批处理完成',current:'本轮检查完成',retained:'已移入待处理材料',needs_repair:'归线材料待修复',rebuilt:'计划已重建',blocked:'部分聊天等待处理',retry_wait:'等待自动重试'};
  async function call(action,body) {
    const response=await fetch('/__serein/pipeline/'+action,body===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    const result=await response.json();
    if(!response.ok)throw new Error(result.detail || '整理暂未完成，原话会保留，请稍后重试。');
    return result;
  }
  function accept(result){
    const skipped=confirmedSkippedBatches.current;
    const current={...result,
      pending_materials:(result.pending_materials||[]).map(item=>skipped.has(item.batch_id)?{...item,status:'resolved_skipped'}:item),
      blocked_scopes:(result.blocked_scopes||[]).filter(item=>!skipped.has(item.batch_id)),
      paused_batches:(result.paused_batches||[]).filter(item=>!skipped.has(item.batch_id))};
    if(['queued','running'].includes(current.status)){
      current.result=null;
      current.error='';
    }
    // Skipping is terminal even if the follow-up refresh fails or an old poll
    // still contains the previous hold. Other batches keep their own state.
    if(!['queued','running'].includes(current.status)&&skipped.has(current.batch_id||current.result?.batch_id)){
      current.status='idle';current.stage='current';current.result=null;current.batch_id=null;current.error='';
    }
    if(current.status==='blocked'&&!current.blocked_scopes.length&&!current.paused_batches.length){current.status='idle';current.stage='current';}
    acceptedVersion.current++;setWork(current);setTask(current.status==='awaiting_agent'?current.result:null);
  }
  async function showProgress() {
    setProgressBusy(true);
    try {setProgressReport(await call('progress'));setStatus('');}
    catch(error){setStatus(error.message);}finally{setProgressBusy(false);}
  }
  useEffect(()=>{
    mounted.current=true;
    return()=>{mounted.current=false;};
  },[]);
  useEffect(()=>{
    if(!active)return;
    instanceSettings().then(value=>{if(mounted.current){setLimits(value.pipeline);}}).catch(error=>{if(mounted.current)setStatus(error.message);});
    const saved=event=>setLimits(event.detail.pipeline);window.addEventListener('serein:settings-saved',saved);
    return()=>{window.removeEventListener('serein:settings-saved',saved);};
  },[active]);
  useVisiblePolling(active,2000,async current=>{
    const version=acceptedVersion.current;
    try{const result=await call('status');if(current()&&version===acceptedVersion.current)accept(result);}
    catch(error){if(current()&&version===acceptedVersion.current)setStatus(error.message);}
  });
  async function next() {
    if(busy||running)return;
    setRestoreReceipt('');setBusy(true);setStatus('正在提交后台整理任务…');
    try {
      const result=await call('next',{include_recent:true});accept(result);setOutput('');
      setStatus(result.status==='queued'?'后台任务已提交，等待执行。':pipelineReceipt(result));
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  function beginRebuild(batchId) {
    setRebuildTarget(typeof batchId==='string'?batchId:repairHold?.batch_id||work?.result?.batch_id||work?.batch_id||'');
    rebuildDialog.current.showModal();
  }
  async function retryBatch(batchId) {
    if(busy||running)return;
    setBusy(true);
    try {
      const result=await call('retry-batch',{batch_id:batchId});
      if(result.status==='busy')throw new Error('整理任务正在运行，请稍后重试。');
      accept(await call('next',{include_recent:true}));
      setStatus('已恢复批次，从失败步骤继续，成功结果保留。');
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  async function retryImage(sha256) {
    if(busy||running)return;
    setBusy(true);
    try {
      const result=await call('retry-image',{sha256});
      if(result.status==='busy')throw new Error('整理任务正在运行，请稍后重试。');
      accept(await call('status'));
      accept(await call('next',{include_recent:true}));
      setStatus('已请求重试这张图片的转录，正在继续整理。');
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  async function restoreBoundary() {
    if(busy||running)return;
    setBusy(true);setRestoreError('');setStatus('');
    try {
      const result=await call('restore-auto-boundary',{confirm:'RESTORE_AUTO_BOUNDARY'});
      if(result.status==='busy')throw new Error('整理任务正在运行，请稍后重试。');
      restoreDialog.current.close();
      const message=`已将 ${result.restored_originals} 条旧原话放回整理池。`;
      setRestoreReceipt(message);
      setStatus('正在请求后台整理…');
      try {
        const task=await call('next',{include_recent:true});
        accept(task);
        setStatus(pipelineReceipt(task));
      }catch(error){
        setStatus('排队请求失败，请查看进度，必要时点“继续”。'+error.message);
      }
    }catch(error){setRestoreError(error.message);setStatus(error.message);}finally{setBusy(false);}
  }
  async function confirmRebuild() {
    if(busy||!rebuildTarget)return;
    setBusy(true);
    try {
      const result=await call('rebuild',{batch_id:rebuildTarget,confirm:'REBUILD_PIPELINE_BATCH'});
      if(result.status!=='rebuilt')throw new Error('整理任务正在运行，请稍后刷新再操作。');
      rebuildDialog.current.close();setRebuildTarget('');setTask(null);setOutput('');
      accept(await call('status'));
      accept(await call('next',{include_recent:true}));
      setStatus('旧计划与模型结果已保留，正在重新归线；已保存的 Event 不变。');
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  async function beginRecovery(action,batchId) {
    if(busy||running)return;
    setBusy(true);setStatus('');
    try {
      const preview=await call('recovery-preview',{batch_id:batchId});
      setRecovery({action,preview});setRecoveryLimit(String(preview.max_input_chars));
      recoveryDialog.current.showModal();
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  async function previewRecovery() {
    if(busy||!recovery)return;
    setBusy(true);
    try {
      const preview=await call('recovery-preview',{batch_id:recovery.preview.batch_id,max_input_chars:Number(recoveryLimit)});
      setRecovery({...recovery,preview});setStatus('');
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  async function confirmRecovery() {
    if(busy||!recovery)return;
    setBusy(true);
    try {
      const skip=recovery.action==='skip';
      const result=await call(skip?'skip-batch':'rebatch',{batch_id:recovery.preview.batch_id,
        confirm:skip?'SKIP_PIPELINE_BATCH':'REBATCH_PIPELINE_BATCH',...(!skip?{max_input_chars:recovery.preview.max_input_chars}:{})});
      if(result.status!==(skip?'skipped_batch':'rebatched'))throw new Error('整理任务正在运行，请稍后刷新再操作。');
      recoveryDialog.current.close();setRecovery(null);setTask(null);setOutput('');
      const message=skip?`已跳过本批 ${result.skipped_originals} 条原话的 Event 整理，原文保留。`:`已拆成 ${result.batches} 批，旧计划与模型结果保留。`;
      setStatus(message);
      if(skip){
        confirmedSkippedBatches.current.add(recovery.preview.batch_id);accept(work);
        try{accept(await call('status'));}
        catch{setStatus(message+' 列表同步暂未完成，可刷新查看。');}
        return;
      }
      try {accept(await call('next',{include_recent:true}));setStatus(message+'后台继续整理。');}
      catch(error){accept(await call('status'));setStatus(message+'后续任务未启动：'+error.message);}
    }catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  function recoveryButtons(batchId) {
    return <><button type="button" disabled={busy||running} onClick={()=>beginRecovery('rebatch',batchId)} aria-label="按更小材料重新整理" title="按更小材料重新整理">拆分</button>
      <button type="button" disabled={busy||running} onClick={()=>beginRecovery('skip',batchId)} aria-label="跳过本批，保留原话" title="跳过本批，保留原话">跳过</button></>;
  }
  function download() {
    const url=URL.createObjectURL(new Blob([JSON.stringify(task,null,2)],{type:'application/json'}));
    const link=document.createElement('a');link.href=url;link.download=task.role+'-task.json';link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
  }
  async function submit() {
    setBusy(true);
    try {const saved=await call('submit',{job_id:task.job_id,output:JSON.parse(output)});setTask(null);setOutput('');
      accept(task.upload_id?(await summarizeFile(task.upload_id)).task:await call('next',{include_recent:true}));
      setStatus(saved.status==='host_deferred'?'Curator 再次遗漏原话，所在审阅范围已留待下轮；原话没有跳过。':'结果已校验并保存，后台继续下一步。');}
    catch(error){setStatus(error.message);}finally{setBusy(false);}
  }
  return <section className="settings-group"><div className="settings-group__heading"><h3>原话整理</h3>
    <p>归线 → 切分与转录 → Event 写作。在“自动摘要管理”页选择执行方式、三阶段模型和整理参数。Scene 由聊天中的 agent 主动写。</p></div>
    <ConversationImport active={active}/>
    <p role="status">{restoreReceipt}{status}</p>
    <p>Event 整理与预计时间 · <button type="button" className="settings-link" disabled={progressBusy} onClick={showProgress} aria-label="查看 Event 整理进度与预计时间" title="查看 Event 整理进度与预计时间">查进度</button></p>
    {progressReport&&<p role="status">本次查看：原话档案 {progressReport.archived} 条 · 已进入整理 {progressReport.admitted} 条 · 已归线 {progressReport.routed} 条 · 已结算 {progressReport.processed} 条 · 当前阶段剩余 {progressReport.pending} 条。{progressMessage(progressReport)}</p>}
    {limits&&<p>{autoMessage}</p>}
    {work?.last_request_rejection&&!running&&<p>上次请求使用了旧版计划{automatic?'，后台会按当前版本重新检查。':'。'}</p>}
    {work?.auto_boundary_originals>0&&<section className="summary-boundary" aria-label="启用前的旧原话">
      <strong>{work.auto_boundary_originals.toLocaleString()} 条旧原话未加入整理</strong>
      <p>重新开启自动摘要只整理新原话。“继续”不会补做这批旧原话。恢复会把这批原话全部放回整理池，可能产生模型费用。</p>
      <button type="button" disabled={busy||running} onClick={()=>{setRestoreError('');restoreDialog.current.showModal();}} aria-label="恢复并整理这批原话" title="恢复并整理这批原话">恢复</button>
    </section>}
    <button type="button" className="settings-link" onClick={onOpenSummary} aria-label="摘要页，管理自动摘要" title="自动摘要管理">摘要页</button>
    {work&&<div aria-live="polite"><p>当前阶段：{stages[work.stage]||work.stage} · 本批已完成 {work.completed||0} 个步骤 · 已保存 {work.events??work.result?.events??0} 条 Event</p>
      {work.prompt_chars>0&&<p>本次提示词 {work.prompt_chars} 字符 · 超时 {work.timeout_seconds} 秒 · 第 {work.attempt||1} 次尝试</p>}
      {work.status==='interrupted'&&<p>任务已中断。{automatic&&'后台会接续已完成的步骤。'}</p>}
      {work.result?.note&&<p>{work.result.note}</p>}
      {explanation&&<button type="button" className="settings-link settlement-link" onClick={()=>{
        const card=document.querySelector(`#imports-pending-materials [data-settlement="${explanation.id}"]`);
        const panel=card?.closest('[role="tabpanel"]');
        if(panel)panel.scrollTop+=card.getBoundingClientRect().top-panel.getBoundingClientRect().top-12;
        card?.focus({preventScroll:true});
      }}>查看暂缓原因和 Writer 进度</button>}
      {curatorOmissions.map((item,index)=>{
        const shared=item.reason==='curator_omission_dependency';
        const ids=item.missing_source_message_ids||[];
        const count=item.deferred_source_message_ids?.length;
        return <p key={index} className="import-error">
          {shared?'连带暂缓：本组和切分漏项的分组共用了原话，不能单独结算。':'切分暂缓：模型没交代这些原话该收录、排除还是暂缓，程序不能把漏填当成排除。'}
          {ids.length>0&&<>原话编号：{ids.join('、')}。</>}
          {count>0&&<>本组暂缓 {count} 条原话。</>}原话保留，未标为跳过。
        </p>;
      })}
      {candidateOverflows.map(item=><p key={item.track_id}>话题 <code>{item.track_id}</code> 有 {item.eligible_active_leaf_count} 条候选事件。后续整理会选取最近 {item.limit} 条，其他事件照常保留。</p>)}
      {work.result?.skipped>0&&<p>本批跳过 {work.result.skipped} 条原话，原始记录仍保留。</p>}
      {work.result?.missing_images?.length>0&&<p>已跳过 {work.result.missing_images.length} 个缺失的图片附件；原话文字保留，未猜补图片内容。</p>}
      {work.failed_images?.length>0&&<details className="settings-disclosure"><summary>图片转录记录（{work.failed_images.length}）</summary>
        <p>缺少转录的图片只记录张数，文字照常参与整理。</p>
        {work.failed_images.map(image=><p key={image.sha256}>图片 {image.sha256.slice(0,8)}{' '}
          <button type="button" disabled={busy||running} onClick={()=>retryImage(image.sha256)} aria-label="重试这张图片" title="重试这张图片">重试</button></p>)}
      </details>}
      {holds.filter(item=>item.hold_status!=='paused_failure').map(item=><p className="import-error" key={item.batch_id}>
        聊天 <code>{item.scope}</code>：{item.hold_status==='needs_repair'?(item.repair_kind==='runtime_contract'?'旧计划版本已变化':'归线材料待检查'):['retry_wait','waiting_materials'].includes(item.hold_status)?(automatic?'等待自动重试':'等待重试'):'归线尚未完成'}。{item.repair_kind==='runtime_contract'?(automatic&&'后台会按当前版本重新检查。'):displayPipelineReason(item.reason)}
        {automatic&&item.next_retry_at&&<> 下次重试：{new Date(item.next_retry_at).toLocaleString()}。</>}
        {' '}原话保留。{automatic&&'同一聊天中的其他独立材料继续处理。'}当日尚未全部结算。
        {item.hold_status==='needs_repair'&&<button type="button" disabled={busy||running} onClick={()=>beginRebuild(item.batch_id)} aria-label="查看重建确认" title="查看重建确认">重建</button>}
        {recoveryButtons(item.batch_id)}
      </p>)}
      {(work.paused_batches||[]).map(batch=><p className="import-error" key={batch.batch_id}>本批等待重试：{displayPipelineReason(batch.reason)} {automatic&&'后台会自动重试，其他独立材料继续处理。'}<button type="button" disabled={busy||running} onClick={()=>retryBatch(batch.batch_id)} aria-label="重试此批次" title="重试此批次">重试</button>{recoveryButtons(batch.batch_id)}</p>)}
      {failedBatch&&<p className="import-error">批次：<code>{failedBatch}</code>。{recoveryButtons(failedBatch)}</p>}
      {failure&&<p className="import-error">{needsRepair?'待修复原因':'失败原因'}：{displayPipelineReason(failure)}</p>}
      {needsRepair&&<p>批次：<code>{repairHold?.batch_id||work.result?.batch_id||work.batch_id}</code>。原话与已完成步骤保留。{automatic&&!repairHold&&(runtimeContractRepair?'后台会按当前版本重新检查。':'后台会重新检查归线材料。')}</p>}
      {task&&<p>等待 {stages[task.role]||task.role}：下载任务交给 Agent，再提交返回的 JSON。</p>}</div>}
    <div className="settings-actions"><button type="button" disabled={busy||running} onClick={next} aria-label={work?.status==='queued'?'等待后台整理…':running?'后台整理中…':runtimeContractRepair?'继续整理其他聊天':needsRepair?'重新校验并继续':'继续整理'}>{work?.status==='queued'?'排队中':running?'整理中':runtimeContractRepair?'继续':needsRepair?'校验':'继续整理'}</button>
      {needsRepair&&<button type="button" disabled={busy||running} onClick={beginRebuild} aria-label={runtimeContractRepair?'查看重建确认':'作废本批计划并重新归线'}>重建</button>}
      {task&&<button type="button" onClick={download} className="settings-icon" aria-label="下载 agent 任务" title="下载 agent 任务"><DownloadSimple size={20} aria-hidden="true"/></button>}</div>
    {task&&<><label className="settings-field"><span>Agent 返回的 JSON</span><textarea rows={8} value={output} onChange={event=>setOutput(event.target.value)}/></label>
      <div className="settings-actions"><button type="button" disabled={busy||!output.trim()} onClick={submit} aria-label="提交并校验" title="提交并校验">提交</button></div></>}
    <dialog ref={rebuildDialog} className="agent-guide" aria-labelledby="pipeline-rebuild-title" onCancel={()=>setRebuildTarget('')}>
      <h3 id="pipeline-rebuild-title">重新生成这批原话的整理计划？</h3>
      <p>若缺少可验证的历史 Track，此次确认会从本批原话重新开始归线；该聊天后续批次也不再引用截断点之前的归线历史。</p>
      <p>批次：<code>{rebuildTarget}</code></p>
      <p>旧的归线、切分和 Writer 结果会保留为历史记录，但不会再用于新计划。尚未处理的原话将重新归线，重新调用模型可能产生费用。</p>
      <p>原话和已经保存的 Event 不会被删除。此操作不会把原话标成已处理或跳过。</p>
      <div className="settings-actions"><button type="button" disabled={busy} onClick={()=>{rebuildDialog.current.close();setRebuildTarget('');}}>取消</button>
        <button type="button" disabled={busy||!rebuildTarget} onClick={confirmRebuild} aria-label="确认作废旧计划并重新归线" title="确认作废旧计划并重新归线">确认</button></div>
      <p role="status">{status}</p>
    </dialog>
    <dialog ref={recoveryDialog} className="agent-guide" aria-labelledby="pipeline-recovery-title" onCancel={()=>setRecovery(null)}>
      {recovery&&<><h3 id="pipeline-recovery-title">{recovery.action==='skip'?'跳过这批 Event 整理？':'按更小材料重新整理'}</h3>
        <p>批次：<code>{recovery.preview.batch_id}</code></p>
        <p>范围：{recovery.preview.originals} 条未整理原话，共 {recovery.preview.original_chars} 字符。<br/>
          {new Date(recovery.preview.first_at).toLocaleString()} — {new Date(recovery.preview.last_at).toLocaleString()}</p>
        <p>原文、旧任务记录和已保存的 Event 保留。只处理上述范围，后续新聊天仍会继续整理。</p>
        {recovery.action==='skip'?<p>确认后，这批原话不再自动生成 Event。尚未完成的对话尾巴不在跳过范围内。</p>:<>
          <label className="settings-field"><span>本批每次最多读取的原话字符</span><input type="number" min="2000" max="100000" value={recoveryLimit} onChange={event=>setRecoveryLimit(event.target.value)}/></label>
          <button type="button" disabled={busy} onClick={previewRecovery} aria-label="查看拆分结果" title="查看拆分结果">预览</button>
          {Number(recoveryLimit)!==recovery.preview.max_input_chars?<p>上限已修改，请重新查看拆分结果。</p>:<>
            <p>按完整问答拆成 {recovery.preview.batches} 批，最大一批 {Math.max(...recovery.preview.batch_chars)} 字符。此上限仅用于本批，不改变全局设置。</p>
            {!recovery.preview.can_rebatch&&<p>当前上限无法继续拆分，可降低上限，或取消后选择跳过本批。</p>}
            {recovery.preview.oversized_batches>0&&<p>其中 {recovery.preview.oversized_batches} 批包含超长完整问答，仍会整包保留，可能再次失败。</p>}
          </>}
          <p>新计划使用当前设置，按顺序重新归线和写作，可能产生模型调用费用。</p>
        </>}
        <div className="settings-actions"><button type="button" disabled={busy} onClick={()=>{recoveryDialog.current.close();setRecovery(null);}}>取消</button>
          <button type="button" disabled={busy||(recovery.action==='rebatch'&&(!recovery.preview.can_rebatch||Number(recoveryLimit)!==recovery.preview.max_input_chars))} onClick={confirmRecovery} aria-label={recovery.action==='skip'?'确认跳过本批':'确认拆小并整理'}>{recovery.action==='skip'?'跳过':'拆分'}</button></div>
        <p role="status">{status}</p></>}
    </dialog>
    <dialog ref={restoreDialog} className="agent-guide" aria-labelledby="pipeline-restore-title">
      <h3 id="pipeline-restore-title">恢复全部启用边界外的旧原话？</h3>
      <p>将全库启用边界外的旧原话全部放回整理池（当前 {(work?.auto_boundary_originals||0).toLocaleString()} 条），并请求后台整理。后续模型调用可能产生费用；已结算和主动跳过的原话不会重跑。</p>
      {restoreError&&<p role="alert" className="import-error">{restoreError}</p>}
      <div className="settings-actions"><button type="button" onClick={()=>restoreDialog.current.close()}>取消</button><button type="button" disabled={busy||running} onClick={restoreBoundary} aria-label="确认恢复并整理" title="确认恢复并整理">恢复</button></div>
    </dialog>
    <PendingMaterials id="imports-pending-materials" active={active} work={work} onChange={accept}/>
    </section>;
}
