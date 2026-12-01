# Crypto Core Tycoon - 실시간 멀티플레이 서버 가이드

이 폴더에는 **전체 유저 랭킹 저장**, **상단 실시간 전체 채팅**, **길드원 접속 중 표시**, **실시간 유저 PvP 선물대결**을 지원하는 Node.js + WebSocket 서버가 들어 있습니다.

## 1. 내 컴퓨터에서 바로 실행하기
```bash
npm install
npm start
```
실행 후 브라우저에서 `http://localhost:3000` 으로 접속하면 게임과 서버가 바로 연결됩니다.

## 2. 무료 클라우드 배포 (Render / Railway / Fly.io)
1. 이 폴더(`crypto-core-server`)를 GitHub 저장소에 올립니다.
2. [Render](https://render.com) 또는 [Railway](https://railway.app)에서 **Web Service**를 생성하고:
   - Build Command: `npm install`
   - Start Command: `npm start`
3. 배포가 완료되어 `https://your-app.onrender.com` 주소를 받으면, 게임 내 **`⚙ 설정 → 🌐 실시간 멀티플레이 서버 연결`** 입력란에 해당 주소를 붙여넣고 **연결**을 누르면 전 세계 모든 플레이어가 실시간으로 연동됩니다.
