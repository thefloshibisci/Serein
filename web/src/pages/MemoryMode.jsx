import { createContext, useContext } from 'react';
export const MemoryModeContext=createContext(null);
export function MemoryMode(){
  const mode=useContext(MemoryModeContext);
  return mode?<button type="button" className="settings-link" onClick={mode.switchMode}>{mode.paged?'切换到缓存自动刷新':'切换到按页读取'}</button>:null;
}
