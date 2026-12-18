/* Apply the saved palette before the first paint. Theme changes never rebuild UI. */
(()=>{
 const key='tbh-control-theme',root=document.documentElement;
 const valid=value=>value==='dark'?'dark':'light';
 const symbols={light:'<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>',dark:'<path d="M20.5 13A9 9 0 0 1 11 3.5 9 9 0 1 0 20.5 13Z"/>'};
 function paint(theme,persist=false){
  root.dataset.theme=valid(theme);
  if(persist)try{localStorage.setItem(key,root.dataset.theme);}catch{}
  for(const button of document.querySelectorAll('[data-theme-toggle]')){
   const next=root.dataset.theme==='dark'?'light':'dark';
   button.setAttribute('aria-label',next==='dark'?'切换深色模式':'切换浅色模式');
   button.setAttribute('title',next==='dark'?'切换深色模式':'切换浅色模式');
   button.innerHTML='<svg class="ui-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'+symbols[next]+'</svg><span>'+(next==='dark'?'深色模式':'浅色模式')+'</span>';
  }
  for(const button of document.querySelectorAll('[data-set-theme]'))button.setAttribute('aria-pressed',String(button.dataset.setTheme===root.dataset.theme));
 }
 let stored='light';try{stored=localStorage.getItem(key);}catch{}
 const urlTheme=new URLSearchParams(location.search).get('theme');
 paint(urlTheme==='dark'||urlTheme==='light'?urlTheme:stored);
 window.TBHTheme={set:theme=>paint(theme,true),get:()=>root.dataset.theme};
 document.addEventListener('DOMContentLoaded',()=>paint(root.dataset.theme));
 let editing=null;
 document.addEventListener('pointerdown',event=>{editing=null;if(!event.target.closest('[data-theme-toggle],[data-set-theme]'))return;const input=document.activeElement;if(input?.matches('input,textarea,[contenteditable=true]'))editing={input,start:input.selectionStart,end:input.selectionEnd};});
 document.addEventListener('click',event=>{const button=event.target.closest('[data-theme-toggle],[data-set-theme]');if(!button)return;paint(button.dataset.setTheme||(root.dataset.theme==='dark'?'light':'dark'),true);if(editing?.input.isConnected){editing.input.focus({preventScroll:true});if(typeof editing.start==='number')try{editing.input.setSelectionRange(editing.start,editing.end);}catch{}}editing=null;});
 window.addEventListener('storage',event=>{if(event.key===key||event.key===null)paint(event.newValue);});
})();
