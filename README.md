为满足广大人民在没有国际互联网连接的情况下看ai成人短剧的需求，特此命令DeepSeek发明该工具下载黄果短剧的视频资源<br/>
Python脚本所需依赖：<br/>
httpx<br/>
cryptography<br/>
ffmpeg<br/>
使用方法：<br/>
  例如 16127 是短剧id<br/>
  python hg_rip_async.py 16127 --list            # 先看集数<br/>
  python hg_rip_async.py 16127 --ep 2            # 单集<br/>
  python hg_rip_async.py 16127 --ep 1-3          # 区间<br/>
  python hg_rip_async.py 16127 --all --workers 12<br/>
  python hg_rip_async.py 16127 --ep 2 --limit 3 --out-dir _test   # 试跑<br/>
  python hg_rip_async.py 16127 --all --mp4 --keep-going # 一键下载该剧所有集<br/>
