(()=>{
 const open=document.getElementById('exportDiagnostics'),dialog=document.getElementById('diagnosticDialog'),preview=document.getElementById('diagnosticPreview'),status=document.getElementById('diagnosticStatus'),save=document.getElementById('saveDiagnostics');
 if(!open||!dialog)return;
 let snapshot=null,generation=0;
 dialog.addEventListener('close',()=>{generation++;snapshot=null;preview.value='';save.disabled=true;});
 open.addEventListener('click',async()=>{
  const current=++generation;snapshot=null;preview.value='';save.disabled=true;open.disabled=true;
  status.textContent='正在准备文件…';dialog.showModal();
  try{
   const value=await api('diagnostic-export');
   if(current!==generation||!dialog.open)return;
   snapshot=JSON.stringify(value,null,2)+'\n';preview.value=snapshot;save.disabled=false;
   status.textContent='文件已生成，包含 '+value.summary.includedClients+' 个客户端和 '+value.connectionHistory.events.length+' 条近期运行记录。';
  }catch{
   if(current===generation){status.textContent='文件生成失败，请关闭后重试。';snapshot=null;preview.value='';save.disabled=true;}
  }finally{open.disabled=false;}
 });
 save.addEventListener('click',()=>{
  if(!snapshot)return;
  const url=URL.createObjectURL(new Blob([snapshot],{type:'application/json'})),link=document.createElement('a');
  link.href=url;link.download='do-assistant-diagnostic-'+new Date().toISOString().replace(/[:.]/g,'-')+'.json';
  document.body.appendChild(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
 });
})();
