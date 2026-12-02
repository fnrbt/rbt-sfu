class SfuClient {
    constructor() {
        this.ws = null;
        this.pc = null;
        this.localStream = null;
        this.participantId = null;
        this.roomId = null;
        this.participants = new Map();
        this.remoteStreams = new Map();
        this.isRecording = false;

        this.simulcastEncodings = [
            { rid: 'q', maxBitrate: 150000, scaleResolutionDownBy: 4 },
            { rid: 'h', maxBitrate: 500000, scaleResolutionDownBy: 2 },
            { rid: 'f', maxBitrate: 1500000 }
        ];

        this.initUI();
    }

    initUI() {
        this.joinBtn = document.getElementById('joinBtn');
        this.leaveBtn = document.getElementById('leaveBtn');
        this.recordBtn = document.getElementById('recordBtn');
        this.toggleVideoBtn = document.getElementById('toggleVideo');
        this.toggleAudioBtn = document.getElementById('toggleAudio');
        this.roomIdInput = document.getElementById('roomId');
        this.displayNameInput = document.getElementById('displayName');
        this.localVideo = document.getElementById('localVideo');
        this.remoteVideosContainer = document.getElementById('remoteVideos');
        this.statusIndicator = document.getElementById('statusIndicator');
        this.statusText = document.getElementById('statusText');
        this.logContainer = document.getElementById('logContainer');
        this.recordingIndicator = document.getElementById('recordingIndicator');

        this.displayNameInput.value = `User-${Math.random().toString(36).substring(2, 6)}`;

        this.joinBtn.addEventListener('click', () => this.join());
        this.leaveBtn.addEventListener('click', () => this.leave());
        this.recordBtn.addEventListener('click', () => this.toggleRecording());
        this.toggleVideoBtn.addEventListener('click', () => this.toggleVideo());
        this.toggleAudioBtn.addEventListener('click', () => this.toggleAudio());
    }

    log(message, type = 'info') {
        const timestamp = new Date().toLocaleTimeString();
        const entry = document.createElement('div');
        entry.className = `log-entry ${type}`;
        entry.innerHTML = `<span class="timestamp">[${timestamp}]</span>${message}`;
        this.logContainer.insertBefore(entry, this.logContainer.firstChild);
        console.log(`[${type}] ${message}`);
    }

    setStatus(status, connected = false, connecting = false) {
        this.statusText.textContent = status;
        this.statusIndicator.classList.remove('connected', 'connecting');
        if (connected) this.statusIndicator.classList.add('connected');
        if (connecting) this.statusIndicator.classList.add('connecting');
    }

    async join() {
        const roomId = this.roomIdInput.value.trim();
        const displayName = this.displayNameInput.value.trim();

        if (!roomId || !displayName) {
            this.log('Please enter room ID and display name', 'error');
            return;
        }

        this.setStatus('Getting media...', false, true);

        try {
            this.localStream = await navigator.mediaDevices.getUserMedia({
                video: {
                    width: { ideal: 1280 },
                    height: { ideal: 720 },
                    frameRate: { ideal: 30 }
                },
                audio: true
            });

            this.localVideo.srcObject = this.localStream;
            this.log('Local media acquired');
        } catch (err) {
            this.log(`Failed to get media: ${err.message}`, 'error');
            this.setStatus('Disconnected');
            return;
        }

        this.setStatus('Connecting...', false, true);
        this.connectWebSocket(roomId, displayName);
    }

    connectWebSocket(roomId, displayName) {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}/ws`;

        this.ws = new WebSocket(wsUrl);

        this.ws.onopen = () => {
            this.log('WebSocket connected');
            this.send({
                type: 'join',
                roomId: roomId,
                displayName: displayName
            });
        };

        this.ws.onmessage = (event) => {
            const msg = JSON.parse(event.data);
            this.handleMessage(msg);
        };

        this.ws.onerror = (error) => {
            this.log(`WebSocket error: ${error}`, 'error');
        };

        this.ws.onclose = () => {
            this.log('WebSocket closed');
            this.setStatus('Disconnected');
            this.cleanup();
        };
    }

    send(msg) {
        if (this.ws && this.ws.readyState === WebSocket.OPEN) {
            this.ws.send(JSON.stringify(msg));
        }
    }

    handleMessage(msg) {
        switch (msg.type) {
            case 'welcome':
                this.handleWelcome(msg);
                break;
            case 'participantJoined':
                this.handleParticipantJoined(msg.participant);
                break;
            case 'participantLeft':
                this.handleParticipantLeft(msg.participantId);
                break;
            case 'trackPublished':
                this.handleTrackPublished(msg.track);
                break;
            case 'trackUnpublished':
                this.handleTrackUnpublished(msg.trackId, msg.participantId);
                break;
            case 'answer':
                this.handleAnswer(msg.sdp);
                break;
            case 'iceCandidate':
                this.handleRemoteIceCandidate(msg.candidate);
                break;
            case 'error':
                this.log(`Server error: ${msg.message}`, 'error');
                break;
            case 'recordingStarted':
                this.isRecording = true;
                this.recordBtn.textContent = 'Stop Recording';
                this.recordingIndicator.classList.add('active');
                this.log('Recording started', 'success');
                break;
            case 'recordingStopped':
                this.isRecording = false;
                this.recordBtn.textContent = 'Start Recording';
                this.recordingIndicator.classList.remove('active');
                this.log('Recording stopped');
                break;
        }
    }

    async handleWelcome(msg) {
        this.participantId = msg.participantId;
        this.roomId = msg.roomId;
        this.log(`Joined room ${msg.roomId} as ${this.participantId}`, 'success');

        for (const participant of msg.participants) {
            this.participants.set(participant.id, participant);
        }

        this.joinBtn.disabled = true;
        this.leaveBtn.disabled = false;
        this.recordBtn.disabled = false;

        await this.createPeerConnection();
        await this.createOffer();
    }

    async createPeerConnection() {
        const config = {
            iceServers: [],
            bundlePolicy: 'max-bundle',
            rtcpMuxPolicy: 'require'
        };

        this.pc = new RTCPeerConnection(config);

        this.pc.onicecandidate = (event) => {
            if (event.candidate) {
                this.send({
                    type: 'iceCandidate',
                    candidate: {
                        candidate: event.candidate.candidate,
                        sdpMid: event.candidate.sdpMid,
                        sdpMLineIndex: event.candidate.sdpMLineIndex
                    }
                });
            }
        };

        this.pc.oniceconnectionstatechange = () => {
            this.log(`ICE state: ${this.pc.iceConnectionState}`);
            switch (this.pc.iceConnectionState) {
                case 'connected':
                case 'completed':
                    this.setStatus('Connected', true);
                    break;
                case 'disconnected':
                    this.setStatus('Disconnected');
                    break;
                case 'failed':
                    this.setStatus('Connection failed');
                    this.log('ICE connection failed', 'error');
                    break;
            }
        };

        this.pc.ontrack = (event) => {
            this.log(`Remote track received: ${event.track.kind}`);
            const stream = event.streams[0];
            if (stream) {
                this.handleRemoteStream(stream, event.track);
            }
        };

        if (this.localStream) {
            for (const track of this.localStream.getTracks()) {
                if (track.kind === 'video') {
                    const sender = this.pc.addTransceiver(track, {
                        direction: 'sendonly',
                        streams: [this.localStream],
                        sendEncodings: this.simulcastEncodings
                    });
                    this.log('Video track added with simulcast');
                } else {
                    this.pc.addTrack(track, this.localStream);
                    this.log('Audio track added');
                }
            }
        }
    }

    async createOffer() {
        try {
            const offer = await this.pc.createOffer();
            await this.pc.setLocalDescription(offer);
            this.log('Offer created and set as local description');

            this.send({
                type: 'offer',
                sdp: offer.sdp
            });
        } catch (err) {
            this.log(`Failed to create offer: ${err.message}`, 'error');
        }
    }

    async handleAnswer(sdp) {
        try {
            await this.pc.setRemoteDescription({
                type: 'answer',
                sdp: sdp
            });
            this.log('Answer set as remote description', 'success');
        } catch (err) {
            this.log(`Failed to set answer: ${err.message}`, 'error');
        }
    }

    handleRemoteIceCandidate(candidate) {
        if (this.pc && candidate) {
            this.pc.addIceCandidate(new RTCIceCandidate(candidate))
                .catch(err => this.log(`Failed to add ICE candidate: ${err.message}`, 'error'));
        }
    }

    handleRemoteStream(stream, track) {
        const existingVideo = document.getElementById(`remote-${stream.id}`);
        if (existingVideo) {
            return;
        }

        const wrapper = document.createElement('div');
        wrapper.className = 'participant-video';
        wrapper.id = `remote-${stream.id}`;

        const header = document.createElement('h4');
        header.textContent = `Remote: ${track.kind}`;

        const video = document.createElement('video');
        video.autoplay = true;
        video.playsinline = true;
        video.srcObject = stream;

        const layerSelector = document.createElement('div');
        layerSelector.className = 'layer-selector';

        ['Low', 'Medium', 'High'].forEach((layer, idx) => {
            const btn = document.createElement('button');
            btn.className = `btn-secondary ${idx === 2 ? 'active' : ''}`;
            btn.textContent = layer;
            btn.addEventListener('click', () => {
                layerSelector.querySelectorAll('button').forEach(b => b.classList.remove('active'));
                btn.classList.add('active');
                this.setPreferredLayer(stream.id, ['l', 'm', 'h'][idx]);
            });
            layerSelector.appendChild(btn);
        });

        wrapper.appendChild(header);
        wrapper.appendChild(video);
        if (track.kind === 'video') {
            wrapper.appendChild(layerSelector);
        }

        this.remoteVideosContainer.appendChild(wrapper);
        this.remoteStreams.set(stream.id, stream);
    }

    setPreferredLayer(trackId, layer) {
        this.send({
            type: 'setLayer',
            trackId: trackId,
            layer: layer
        });
        this.log(`Requested layer ${layer} for track ${trackId}`);
    }

    handleParticipantJoined(participant) {
        this.participants.set(participant.id, participant);
        this.log(`Participant joined: ${participant.displayName}`);
    }

    handleParticipantLeft(participantId) {
        this.participants.delete(participantId);
        this.log(`Participant left: ${participantId}`);

        this.remoteStreams.forEach((stream, id) => {
            const element = document.getElementById(`remote-${id}`);
            if (element) {
                element.remove();
            }
        });
    }

    handleTrackPublished(track) {
        this.log(`Track published: ${track.kind} from ${track.participantId}`);

        if (track.participantId !== this.participantId) {
            this.send({
                type: 'subscribe',
                trackId: track.trackId,
                preferredLayer: 'h'
            });
        }
    }

    handleTrackUnpublished(trackId, participantId) {
        this.log(`Track unpublished: ${trackId}`);
    }

    toggleVideo() {
        if (this.localStream) {
            const videoTrack = this.localStream.getVideoTracks()[0];
            if (videoTrack) {
                videoTrack.enabled = !videoTrack.enabled;
                this.toggleVideoBtn.textContent = videoTrack.enabled ? 'Video Off' : 'Video On';
            }
        }
    }

    toggleAudio() {
        if (this.localStream) {
            const audioTrack = this.localStream.getAudioTracks()[0];
            if (audioTrack) {
                audioTrack.enabled = !audioTrack.enabled;
                this.toggleAudioBtn.textContent = audioTrack.enabled ? 'Mute' : 'Unmute';
            }
        }
    }

    toggleRecording() {
        if (this.isRecording) {
            this.send({ type: 'stopRecording' });
        } else {
            this.send({ type: 'startRecording' });
        }
    }

    leave() {
        this.send({ type: 'leave' });
        this.cleanup();
    }

    cleanup() {
        if (this.pc) {
            this.pc.close();
            this.pc = null;
        }

        if (this.ws) {
            this.ws.close();
            this.ws = null;
        }

        if (this.localStream) {
            this.localStream.getTracks().forEach(track => track.stop());
            this.localStream = null;
        }

        this.localVideo.srcObject = null;
        this.remoteVideosContainer.innerHTML = '';
        this.remoteStreams.clear();
        this.participants.clear();

        this.participantId = null;
        this.roomId = null;
        this.isRecording = false;

        this.joinBtn.disabled = false;
        this.leaveBtn.disabled = true;
        this.recordBtn.disabled = true;
        this.recordBtn.textContent = 'Start Recording';
        this.recordingIndicator.classList.remove('active');

        this.setStatus('Disconnected');
    }
}

const client = new SfuClient();
