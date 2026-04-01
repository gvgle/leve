import { Component, ElementRef, ViewChild, AfterViewInit, OnDestroy, HostListener, PLATFORM_ID, inject, signal } from '@angular/core';
import { DecimalPipe, isPlatformBrowser } from '@angular/common';
import * as THREE from 'three';

@Component({
  selector: 'app-root',
  imports: [DecimalPipe],
  template: `
    <div class="relative w-full h-screen overflow-hidden bg-black font-sans" [class.glitch-active]="takingDamage()">
      <canvas #gameCanvas class="w-full h-full block transition-transform duration-100" [style.transform]="takingDamage() ? 'scale(1.05)' : 'scale(1)'"></canvas>
      
      <!-- UI Overlay -->
      <div class="absolute inset-0 pointer-events-none flex flex-col justify-between p-6 z-10">
        <!-- Dynamic Red Pulse Vignette -->
        <div class="absolute inset-0 bg-[radial-gradient(circle,transparent_30%,rgba(255,0,0,0.4)_100%)] transition-opacity duration-500"
             [style.opacity]="0.3 + (1 - monsterDistance / maxMonsterDistance) * 0.7"
             [class.animate-pulse-fast]="monsterDistance < 15"></div>
        
        <!-- Top Left Timer -->
        @if (gameStarted() && !gameOver()) {
          <div class="self-start bg-black/60 backdrop-blur-md border-l-4 border-green-500 p-4 rounded-r-lg shadow-[10px_0_20px_rgba(0,0,0,0.5)]">
            <div class="flex flex-col">
              <span class="text-green-500/60 font-mono text-[10px] tracking-[0.3em] uppercase mb-1">System.Timer_Active</span>
              <div class="flex items-baseline gap-2">
                <span class="text-green-500 font-mono text-4xl font-bold tabular-nums tracking-tighter shadow-green-500/20 drop-shadow-md">
                  {{ score() | number:'1.2-2' }}
                </span>
                <span class="text-green-500/80 font-mono text-sm uppercase tracking-widest">sec</span>
              </div>
            </div>
          </div>
        }

        <!-- Bottom Bar (Stamina Only) -->
        @if (gameStarted() && !gameOver()) {
          <div class="w-full max-w-2xl mx-auto flex flex-col gap-2 mt-auto mb-4">
            <!-- Stamina Bar -->
            <div class="bg-black/80 p-4 rounded-lg border border-blue-900 backdrop-blur-sm">
              <div class="flex justify-between text-blue-500 font-mono text-xs mb-2 tracking-widest">
                <span>STAMINA</span>
                <span>SHIFT TO SPRINT</span>
              </div>
              <div class="h-2 bg-gray-900 rounded-full overflow-hidden relative border border-gray-700">
                <div class="absolute top-0 bottom-0 left-0 bg-blue-600 transition-all duration-100 shadow-[0_0_10px_blue]" 
                     [style.width.%]="stamina()">
                </div>
              </div>
            </div>
          </div>
        }
      </div>

      <!-- Start Screen -->
      @if (!gameStarted() && !gameOver()) {
        <div class="absolute inset-0 flex flex-col items-center justify-center bg-black/80 text-white z-20 backdrop-blur-sm">
          <h1 class="text-8xl font-bold text-red-600 mb-2 tracking-tighter" style="text-shadow: 0 0 30px red; font-family: 'Impact', sans-serif;">RUN</h1>
          <p class="text-xl mb-12 font-mono text-red-400 tracking-widest">DO NOT STOP</p>
          
          <div class="flex gap-8 mb-12 text-gray-400 font-mono text-sm">
            <div class="flex flex-col items-center">
              <div class="flex gap-2 mb-2">
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">A/D</kbd>
                <span class="mx-2">或</span>
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">左右拖动</kbd>
              </div>
              <span>左右移动</span>
            </div>
            <div class="flex flex-col items-center">
              <div class="flex gap-2 mb-2">
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">SPACE</kbd>
                <span class="mx-2">或</span>
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">向上滑动</kbd>
              </div>
              <span>跳跃</span>
            </div>
            <div class="flex flex-col items-center">
              <div class="flex gap-2 mb-2">
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">S/↓</kbd>
                <span class="mx-2">或</span>
                <kbd class="px-3 py-2 bg-gray-800 rounded border border-gray-600">向下滑动</kbd>
              </div>
              <span>回头看</span>
            </div>
          </div>

          <button (click)="startGame()" class="pointer-events-auto px-12 py-4 bg-red-900 hover:bg-red-700 text-white font-bold rounded text-2xl transition-all border-2 border-red-500 shadow-[0_0_20px_rgba(255,0,0,0.6)] hover:scale-105 hover:shadow-[0_0_40px_rgba(255,0,0,0.8)]">
            开始逃跑
          </button>
        </div>
      }

      <!-- Game Over Screen -->
      @if (gameOver()) {
        <div class="absolute inset-0 flex flex-col items-center justify-center bg-red-950/90 text-white z-20 backdrop-blur-md">
          <h1 class="text-8xl font-bold text-red-500 mb-4 tracking-tighter" style="text-shadow: 0 0 30px black; font-family: 'Impact', sans-serif;">被抓住了</h1>
          <p class="text-3xl mb-2 font-mono text-white">你存活了</p>
          <p class="text-6xl mb-12 font-mono text-red-400 font-bold">{{ score() | number:'1.2-2' }}秒</p>
          
          <button (click)="startGame()" class="pointer-events-auto px-12 py-4 bg-black hover:bg-gray-900 text-red-500 font-bold rounded text-2xl transition-all border-2 border-red-500 shadow-[0_0_20px_rgba(255,0,0,0.4)] hover:scale-105">
            再试一次
          </button>
        </div>
      }
      
      <!-- Damage Overlay -->
      <div class="absolute inset-0 pointer-events-none transition-opacity duration-150 z-20"
           [class.opacity-0]="!takingDamage()"
           [class.opacity-100]="takingDamage()"
           style="box-shadow: inset 0 0 150px rgba(255,0,0,1); background: radial-gradient(circle, transparent 30%, rgba(255,0,0,0.4) 100%);">
           <div class="absolute inset-0 bg-red-600/20 mix-blend-overlay animate-glitch"></div>
      </div>
      
      <!-- Look Back Overlay -->
      <div class="absolute inset-0 pointer-events-none transition-opacity duration-200 z-15"
           [class.opacity-0]="!lookingBack()"
           [class.opacity-100]="lookingBack()"
           style="box-shadow: inset 0 0 150px rgba(0,0,0,0.9);">
      </div>

      <audio #bgMusic loop src="https://raw.githubusercontent.com/gvgle/sb/main/M800002TbCVK1fx02D.mp3"></audio>
    </div>
  `,
  styles: [`
    :host { display: block; }
    @keyframes glitch {
      0% { transform: translate(0); clip-path: inset(0 0 0 0); }
      20% { transform: translate(-10px, 5px); clip-path: inset(10% 0 40% 0); }
      40% { transform: translate(10px, -5px); clip-path: inset(50% 0 10% 0); }
      60% { transform: translate(-5px, 10px); clip-path: inset(30% 0 60% 0); }
      80% { transform: translate(5px, -10px); clip-path: inset(70% 0 20% 0); }
      100% { transform: translate(0); clip-path: inset(0 0 0 0); }
    }
    .animate-glitch {
      animation: glitch 0.1s infinite;
    }
    .glitch-active {
      filter: saturate(3) contrast(1.5) hue-rotate(-10deg);
    }
    @keyframes pulse-fast {
      0%, 100% { opacity: 0.4; transform: scale(1); }
      50% { opacity: 1; transform: scale(1.05); }
    }
    .animate-pulse-fast {
      animation: pulse-fast 0.3s infinite;
    }
  `]
})
export class App implements AfterViewInit, OnDestroy {
  @ViewChild('gameCanvas') canvasRef!: ElementRef<HTMLCanvasElement>;
  @ViewChild('bgMusic') bgMusicRef!: ElementRef<HTMLAudioElement>;
  
  gameStarted = signal(false);
  gameOver = signal(false);
  takingDamage = signal(false);
  lookingBack = signal(false);
  score = signal(0);
  stamina = signal(100);
  
  // Game state
  private speed = 25;
  private baseSpeed = 25;
  private sprintSpeedMultiplier = 1.8;
  private isSprinting = false;
  private isTouching = false;
  monsterDistance = 40;
  maxMonsterDistance = 50;
  
  private keys: Record<string, boolean> = {};
  
  // Touch tracking
  private touchStartX = 0;
  private touchStartY = 0;
  private lastTouchX = 0;
  
  // Jump physics
  private playerY = 0;
  private velocityY = 0;
  private isJumping = false;
  private gravity = -50;
  private jumpStrength = 20;
  
  // Three.js
  private scene!: THREE.Scene;
  private camera!: THREE.PerspectiveCamera;
  private renderer!: THREE.WebGLRenderer;
  private animationFrameId: number | null = null;
  
  private playerX = 0;
  private targetPlayerX = 0;
  private corridorWidth = 14;
  
  private obstacles: THREE.Object3D[] = [];
  
  private corridorSegments: THREE.Group[] = [];
  private segmentLength = 50;
  
  private particles: THREE.Points[] = [];
  
  private horde!: THREE.Group;
  private ironDoors: { mesh: THREE.Group, isOpen: boolean, zPos: number, side: number }[] = [];
  
  private gameStartTime = 0;
  
  // Shake effect
  private shakeIntensity = 0;
  
  private platformId = inject(PLATFORM_ID);
  
  ngAfterViewInit() {
    if (isPlatformBrowser(this.platformId)) {
      this.initThreeJs();
    }
  }
  
  ngOnDestroy() {
    if (isPlatformBrowser(this.platformId)) {
      if (this.animationFrameId !== null) {
        cancelAnimationFrame(this.animationFrameId);
      }
      window.removeEventListener('resize', this.onWindowResize);
    }
  }
  
  @HostListener('window:keydown', ['$event'])
  handleKeyDown(event: KeyboardEvent) {
    this.keys[event.code] = true;
    if (event.code === 'Space' || event.code === 'ArrowUp' || event.code === 'KeyW') {
      this.jump();
    }
    if (event.code === 'ArrowDown' || event.code === 'KeyS') {
      this.lookingBack.set(true);
    }
    if (event.code === 'ShiftLeft' || event.code === 'ShiftRight') {
      this.isSprinting = true;
    }
  }
  
  @HostListener('window:keyup', ['$event'])
  handleKeyUp(event: KeyboardEvent) {
    this.keys[event.code] = false;
    if (event.code === 'ArrowDown' || event.code === 'KeyS') {
      this.lookingBack.set(false);
    }
    if (event.code === 'ShiftLeft' || event.code === 'ShiftRight') {
      this.isSprinting = false;
    }
  }

  @HostListener('window:touchstart', ['$event'])
  handleTouchStart(event: TouchEvent) {
    this.isTouching = true;
    this.touchStartX = event.touches[0].clientX;
    this.touchStartY = event.touches[0].clientY;
    this.lastTouchX = this.touchStartX;
  }

  @HostListener('window:touchmove', ['$event'])
  handleTouchMove(event: TouchEvent) {
    if (!this.gameStarted() || this.gameOver()) return;
    const currentX = event.touches[0].clientX;
    const currentY = event.touches[0].clientY;
    
    // Continuous horizontal movement
    const dx = currentX - this.lastTouchX;
    const sensitivity = 14 / (isPlatformBrowser(this.platformId) ? window.innerWidth : 1); 
    this.targetPlayerX += dx * sensitivity * 1.5; 
    this.targetPlayerX = Math.max(-this.corridorWidth/2 + 1, Math.min(this.corridorWidth/2 - 1, this.targetPlayerX));
    
    this.lastTouchX = currentX;

    // Check for swipe up or down
    const dy = currentY - this.touchStartY;
    if (dy < -40 && !this.isJumping) {
      this.jump();
      this.touchStartY = currentY; // Reset to prevent multiple jumps from one swipe
    } else if (dy > 40) {
      this.lookingBack.set(true);
    }
  }

  @HostListener('window:touchend')
  handleTouchEnd() {
    this.isTouching = false;
    this.lookingBack.set(false);
  }

  private jump() {
    if (!this.isJumping) {
      this.velocityY = this.jumpStrength;
      this.isJumping = true;
    }
  }

  private initThreeJs() {
    if (!isPlatformBrowser(this.platformId)) return;
    const canvas = this.canvasRef.nativeElement;
    
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color(0x440000); 
    this.scene.fog = new THREE.FogExp2(0x440000, 0.035); // Denser, redder fog
    
    this.camera = new THREE.PerspectiveCamera(80, window.innerWidth / window.innerHeight, 0.1, 250);
    
    this.renderer = new THREE.WebGLRenderer({ canvas, antialias: true });
    this.renderer.setSize(window.innerWidth, window.innerHeight);
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
    
    // Lighting
    const ambientLight = new THREE.AmbientLight(0x660000, 0.5); // Stronger red ambient
    this.scene.add(ambientLight);
    
    // Add a light attached to the camera
    const cameraLight = new THREE.PointLight(0xff0000, 1.2, 12); // Intense red light
    cameraLight.position.set(0, 0, 0);
    this.camera.add(cameraLight);
    
    // Build initial corridor
    for (let i = 0; i < 12; i++) {
      this.createCorridorSegment(i * -this.segmentLength + 200);
    }
    
    // Create Horde
    this.createHorde();
    
    // Create Gun
    // this.createGun();
    
    window.addEventListener('resize', this.onWindowResize.bind(this));
    
    // Render initial frame
    this.camera.position.set(0, 2, 0);
    this.camera.lookAt(0, 2, -1);
    this.renderer.render(this.scene, this.camera);
  }
  
  private createCorridorSegment(zPos: number) {
    const group = new THREE.Group();
    group.position.z = zPos;
    
    // Floor
    const floorGeo = new THREE.PlaneGeometry(this.corridorWidth, this.segmentLength);
    const floorMat = new THREE.MeshStandardMaterial({ 
      color: 0x333333,
      roughness: 0.7,
      metalness: 0.1
    });
    const floor = new THREE.Mesh(floorGeo, floorMat);
    floor.rotation.x = -Math.PI / 2;
    group.add(floor);
    
    // Ceiling
    const ceilingGeo = new THREE.PlaneGeometry(this.corridorWidth, this.segmentLength);
    const ceilingMat = new THREE.MeshStandardMaterial({ 
      color: 0x111111,
      roughness: 0.9
    });
    const ceiling = new THREE.Mesh(ceilingGeo, ceilingMat);
    ceiling.rotation.x = Math.PI / 2;
    ceiling.position.y = 6;
    group.add(ceiling);
    
    // Walls
    const wallGeo = new THREE.PlaneGeometry(this.segmentLength, 6);
    
    // Create a striped pattern for walls (hospital/hotel look)
    let canvas: HTMLCanvasElement | null = null;
    if (isPlatformBrowser(this.platformId)) {
      canvas = document.createElement('canvas');
      canvas.width = 256;
      canvas.height = 256;
      const ctx = canvas.getContext('2d')!;
      ctx.fillStyle = '#dddddd';
      ctx.fillRect(0, 0, 256, 256);
      ctx.fillStyle = '#880000'; // Red stripe
      ctx.fillRect(0, 100, 256, 20);
      ctx.fillStyle = '#444444'; // Baseboard
      ctx.fillRect(0, 230, 256, 26);
    }
    
    const wallTex = canvas ? new THREE.CanvasTexture(canvas) : new THREE.Texture();
    wallTex.wrapS = THREE.RepeatWrapping;
    wallTex.wrapT = THREE.RepeatWrapping;
    wallTex.repeat.set(this.segmentLength / 4, 1);
    
    const wallMat = new THREE.MeshStandardMaterial({ 
      map: wallTex,
      roughness: 0.8
    });
    
    const leftWall = new THREE.Mesh(wallGeo, wallMat);
    leftWall.rotation.y = Math.PI / 2;
    leftWall.position.set(-this.corridorWidth / 2, 3, 0);
    group.add(leftWall);
    
    const rightWall = new THREE.Mesh(wallGeo, wallMat);
    rightWall.rotation.y = -Math.PI / 2;
    rightWall.position.set(this.corridorWidth / 2, 3, 0);
    group.add(rightWall);
    
    // Add Iron Doors (Alcoves)
    if (Math.random() < 0.4) {
      const isLeft = Math.random() > 0.5;
      const doorX = isLeft ? -this.corridorWidth / 2 + 0.1 : this.corridorWidth / 2 - 0.1;
      const isOpen = Math.random() > 0.5; // Some doors are open, acting as alcoves
      
      const doorGroup = new THREE.Group();
      doorGroup.position.set(doorX, 0, 0);
      if (!isLeft) doorGroup.rotation.y = Math.PI;
      
      // Door frame
      const frameGeo = new THREE.BoxGeometry(0.5, 5, 3);
      const frameMat = new THREE.MeshStandardMaterial({ color: 0x222222, metalness: 0.8 });
      const frame = new THREE.Mesh(frameGeo, frameMat);
      frame.position.y = 2.5;
      doorGroup.add(frame);
      
      // The iron door itself
      const doorMeshGeo = new THREE.BoxGeometry(0.2, 4.8, 2.8);
      const doorMeshMat = new THREE.MeshStandardMaterial({ color: 0x444444, metalness: 0.9, roughness: 0.4 });
      const doorMesh = new THREE.Mesh(doorMeshGeo, doorMeshMat);
      doorMesh.position.y = 2.5;
      
      if (isOpen) {
        // Door is open, creating an alcove
        doorMesh.position.z = 1.4;
        doorMesh.rotation.y = Math.PI / 2;
        doorMesh.position.x = -1.4;
      }
      
      doorGroup.add(doorMesh);
      group.add(doorGroup);
      
      this.ironDoors.push({
        mesh: doorGroup,
        isOpen: isOpen,
        zPos: zPos,
        side: isLeft ? -1 : 1
      });
    }
    
    // Lights on ceiling
    for (let i = 0; i < 2; i++) {
      const lightZ = (i - 0.5) * (this.segmentLength / 2);
      
      const lightGeo = new THREE.BoxGeometry(3, 0.1, 0.8);
      const lightMat = new THREE.MeshBasicMaterial({ color: 0xff0000 }); // Pure red
      const lightMesh = new THREE.Mesh(lightGeo, lightMat);
      lightMesh.position.set(0, 5.9, lightZ);
      group.add(lightMesh);
      
      const pLight = new THREE.PointLight(0xff0000, 2.5, 30); // Much brighter red lights
      pLight.position.set(0, 5.5, lightZ);
      group.add(pLight);
    }
    
    this.scene.add(group);
    this.corridorSegments.push(group);
  }
  
  private createHorde() {
    this.horde = new THREE.Group();
    
    // Create a dense pack of shadowy figures
    for (let i = 0; i < 60; i++) {
      const monsterGeo = new THREE.CapsuleGeometry(0.6 + Math.random()*0.3, 1.5 + Math.random(), 4, 8);
      const monsterMat = new THREE.MeshBasicMaterial({ color: 0x050000 });
      const monster = new THREE.Mesh(monsterGeo, monsterMat);
      
      monster.position.set(
        (Math.random() - 0.5) * (this.corridorWidth - 2),
        1.5,
        (Math.random() - 0.5) * 15
      );
      
      // Glowing red eyes (facing negative Z, towards the player)
      const eyeGeo = new THREE.SphereGeometry(0.15);
      const eyeMat = new THREE.MeshBasicMaterial({ color: 0xff0000 });
      
      const leftEye = new THREE.Mesh(eyeGeo, eyeMat);
      leftEye.position.set(-0.25, 1.0, -0.5);
      monster.add(leftEye);
      
      const rightEye = new THREE.Mesh(eyeGeo, eyeMat);
      rightEye.position.set(0.25, 1.0, -0.5);
      monster.add(rightEye);
      
      this.horde.add(monster);
    }
    
    this.scene.add(this.horde);
  }


  private spawnObstacle() {
    const types = ['bed', 'cart', 'boxes', 'barricade'];
    const type = types[Math.floor(Math.random() * types.length)];
    
    const group = new THREE.Group();
    
    if (type === 'bed') {
      // Hospital bed
      const mattressGeo = new THREE.BoxGeometry(2.5, 0.4, 4);
      const mattressMat = new THREE.MeshStandardMaterial({ color: 0xaaaaaa });
      const mattress = new THREE.Mesh(mattressGeo, mattressMat);
      mattress.position.y = 1;
      group.add(mattress);
      
      const frameGeo = new THREE.BoxGeometry(2.6, 0.2, 4.2);
      const frameMat = new THREE.MeshStandardMaterial({ color: 0x333333, metalness: 0.8 });
      const frame = new THREE.Mesh(frameGeo, frameMat);
      frame.position.y = 0.7;
      group.add(frame);
    } else if (type === 'cart') {
      // Medical cart
      const cartGeo = new THREE.BoxGeometry(1.5, 2, 2);
      const cartMat = new THREE.MeshStandardMaterial({ color: 0x8899aa, metalness: 0.5 });
      const cart = new THREE.Mesh(cartGeo, cartMat);
      cart.position.y = 1;
      group.add(cart);
    } else if (type === 'boxes') {
      // Stack of boxes
      for (let i=0; i<3; i++) {
        const boxGeo = new THREE.BoxGeometry(1.5, 1.5, 1.5);
        const boxMat = new THREE.MeshStandardMaterial({ color: 0x664422 });
        const box = new THREE.Mesh(boxGeo, boxMat);
        box.position.set(
          (Math.random() - 0.5) * 0.5,
          0.75 + i * 1.5,
          (Math.random() - 0.5) * 0.5
        );
        box.rotation.y = Math.random() * Math.PI;
        group.add(box);
      }
    } else if (type === 'barricade') {
      // Wall of Body Bags (Must jump) - Fits the horror/hospital theme better
      const bagCount = 8;
      for (let i = 0; i < bagCount; i++) {
        const bagGeo = new THREE.CapsuleGeometry(0.5, 1.2, 4, 8);
        const bagMat = new THREE.MeshStandardMaterial({ 
          color: 0x050505, 
          roughness: 0.3,
          metalness: 0.1 
        });
        const bag = new THREE.Mesh(bagGeo, bagMat);
        
        // Stack them across the corridor
        const xPos = ((i / (bagCount - 1)) - 0.5) * this.corridorWidth;
        bag.position.set(
          xPos + (Math.random() - 0.5) * 0.5,
          0.5 + Math.random() * 0.3,
          (Math.random() - 0.5) * 0.5
        );
        bag.rotation.z = Math.PI / 2 + (Math.random() - 0.5) * 0.2;
        bag.rotation.y = (Math.random() - 0.5) * 0.4;
        group.add(bag);
      }
      
      // Add a second layer on top
      for (let i = 0; i < bagCount - 1; i++) {
        const bagGeo = new THREE.CapsuleGeometry(0.45, 1.1, 4, 8);
        const bagMat = new THREE.MeshStandardMaterial({ color: 0x080808, roughness: 0.4 });
        const bag = new THREE.Mesh(bagGeo, bagMat);
        
        const xPos = ((i / (bagCount - 2)) - 0.5) * (this.corridorWidth - 2);
        bag.position.set(
          xPos + (Math.random() - 0.5) * 0.5,
          1.2 + Math.random() * 0.3,
          (Math.random() - 0.5) * 0.5
        );
        bag.rotation.z = Math.PI / 2;
        group.add(bag);
      }
    }
    
    // Random lane or centered for barricade
    let lane = 0;
    if (type !== 'barricade') {
      // More randomized X to prevent safe spots
      lane = (Math.random() - 0.5) * (this.corridorWidth - 3);
    }
    
    // Spawn far ahead (negative Z)
    group.position.set(lane, 0, -120);
    
    this.scene.add(group);
    
    // Add bounding box for collision
    const bbox = new THREE.Box3().setFromObject(group);
    group.userData['bbox'] = bbox;
    
    this.obstacles.push(group);
  }


  startGame() {
    this.gameStarted.set(true);
    this.gameOver.set(false);
    this.score.set(0);
    this.speed = this.baseSpeed;
    this.monsterDistance = 40;
    this.playerX = 0;
    this.targetPlayerX = 0;
    this.shakeIntensity = 0;
    this.lookingBack.set(false);
    this.stamina.set(100);
    this.isSprinting = false;
    this.gameStartTime = performance.now();
    
    // Clear obstacles
    this.obstacles.forEach(obs => this.scene.remove(obs));
    this.obstacles = [];

    // Play music
    if (this.bgMusicRef) {
      this.bgMusicRef.nativeElement.volume = 0.5;
      this.bgMusicRef.nativeElement.play().catch(e => console.log('Audio play failed:', e));
    }
    
    if (this.animationFrameId !== null) {
      cancelAnimationFrame(this.animationFrameId);
    }
    
    let lastTime = performance.now();
    
    const animate = (time: number) => {
      if (!this.gameStarted() || this.gameOver()) return;
      
      const delta = Math.min((time - lastTime) / 1000, 0.1); // Cap delta to prevent huge jumps
      lastTime = time;
      
      this.update(delta);
      this.renderer.render(this.scene, this.camera);
      
      this.animationFrameId = requestAnimationFrame(animate);
    };
    
    this.animationFrameId = requestAnimationFrame(animate);
  }
  
  private update(delta: number) {
    if (!isPlatformBrowser(this.platformId)) return;
    
    // Real-time score update from game start
    this.score.set((performance.now() - this.gameStartTime) / 1000);

    // Player movement
    const moveSpeed = 25;
    if (this.keys['ArrowLeft'] || this.keys['KeyA']) {
      this.targetPlayerX -= moveSpeed * delta;
    }
    if (this.keys['ArrowRight'] || this.keys['KeyD']) {
      this.targetPlayerX += moveSpeed * delta;
    }
    
    // Clamp player position
    let maxLimit = (this.corridorWidth / 2) - 1.5;
    
    // Check if near an open iron door to allow moving further out
    for (const door of this.ironDoors) {
      if (!door.mesh.parent) continue;
      const doorAbsZ = door.mesh.parent.position.z;
      // If player is near the door (Z is around 0)
      if (door.isOpen && Math.abs(doorAbsZ) < 4) {
        if ((door.side === -1 && this.targetPlayerX < 0) || (door.side === 1 && this.targetPlayerX > 0)) {
          maxLimit += 2.5; // Allow moving into the alcove
          break;
        }
      }
    }
    
    this.targetPlayerX = Math.max(-maxLimit, Math.min(maxLimit, this.targetPlayerX));
    
    // Smooth movement
    this.playerX += (this.targetPlayerX - this.playerX) * 15 * delta;
    
    // Jump physics
    if (this.isJumping) {
      this.velocityY += this.gravity * delta;
      this.playerY += this.velocityY * delta;
      
      if (this.playerY <= 0) {
        this.playerY = 0;
        this.velocityY = 0;
        this.isJumping = false;
      }
    }
    
    // Camera position (First Person)
    this.camera.position.x = this.playerX;
    
    // Head bobbing and jumping
    const runTime = performance.now() * 0.015;
    this.camera.position.y = 2.5 + this.playerY + (this.isJumping ? 0 : Math.abs(Math.sin(runTime)) * 0.2);
    
    // Apply shake (Hit shake + Time-based shake)
    const timeShake = Math.min(0.4, this.score() / 600); // Gradually increase shake up to 10 minutes
    const totalShake = this.shakeIntensity + timeShake;
    
    if (totalShake > 0) {
      this.camera.position.x += (Math.random() - 0.5) * totalShake;
      this.camera.position.y += (Math.random() - 0.5) * totalShake;
      
      if (this.shakeIntensity > 0) {
        this.shakeIntensity -= delta * 5;
        if (this.shakeIntensity < 0) this.shakeIntensity = 0;
      }
    }
    
    // Look direction
    if (this.lookingBack()) {
      this.camera.rotation.y = Math.PI;
      this.camera.rotation.z = 0;
    } else {
      // Look forward (negative Z)
      this.camera.rotation.y = (this.playerX - this.targetPlayerX) * -0.05; // Lean into turns
      this.camera.rotation.z = Math.sin(runTime * 0.5) * 0.02; // Slight tilt
    }
    
    // Stamina and Sprinting
    let currentSpeed = this.speed;
    if (this.isSprinting && this.stamina() > 0) {
      currentSpeed *= this.sprintSpeedMultiplier;
      this.stamina.update(s => Math.max(0, s - 20 * delta));
    } else {
      this.stamina.update(s => Math.min(100, s + 10 * delta));
    }
    
    // Move corridor (simulating forward movement)
    const moveDist = currentSpeed * delta;
    
    this.corridorSegments.forEach(segment => {
      segment.position.z += moveDist;
      if (segment.position.z > 200) {
        segment.position.z -= this.segmentLength * this.corridorSegments.length;
      }
    });
    
    // Manage obstacles
    if (Math.random() < 0.02 + (this.score() / 800)) {
      this.spawnObstacle();
    }
    
    // Player bounding box for collision (centered at camera position)
    const playerBBox = new THREE.Box3(
      new THREE.Vector3(this.playerX - 0.5, this.playerY, -0.5),
      new THREE.Vector3(this.playerX + 0.5, this.playerY + 2, 0.5)
    );
    
    for (let i = this.obstacles.length - 1; i >= 0; i--) {
      const obs = this.obstacles[i];
      obs.position.z += moveDist;
      
      // Update obstacle bbox
      const obsBBox = new THREE.Box3().setFromObject(obs);
      
      // Collision detection
      if (playerBBox.intersectsBox(obsBBox)) {
        // Hit!
        this.speed = Math.max(5, this.speed - 15);
        this.createDamageParticles(obs.position.clone());
        this.scene.remove(obs);
        this.obstacles.splice(i, 1);
        
        // Effects
        this.shakeIntensity = 1.5;
        this.takingDamage.set(true);
        setTimeout(() => this.takingDamage.set(false), 200);
        
        // Push horde closer immediately
        this.monsterDistance -= 8;
        
        continue;
      }
      
      // Remove passed obstacles
      if (obs.position.z > 10) {
        this.scene.remove(obs);
        this.obstacles.splice(i, 1);
      }
    }
    
    // Recover speed
    const targetSpeed = this.baseSpeed + (this.score() / 16); // Gradually gets faster
    if (this.speed < targetSpeed) {
      this.speed += 5 * delta;
    }
    
    // Update horde
    // Horde moves at a speed that increases over time
    const hordeSpeed = 15 + (this.score() / 32); 
    
    if (currentSpeed > hordeSpeed) {
      this.monsterDistance += (currentSpeed - hordeSpeed) * delta * 0.5;
    } else {
      this.monsterDistance -= (hordeSpeed - currentSpeed) * delta;
    }
    
    this.monsterDistance = Math.min(this.maxMonsterDistance, this.monsterDistance);
    
    // Position horde behind player (positive Z)
    this.horde.position.z = this.monsterDistance;
    
    // Horde slowly centers on player
    this.horde.position.x += (this.playerX - this.horde.position.x) * 2 * delta;
    
    // Animate horde
    this.horde.children.forEach((monster, i) => {
      monster.position.y = 1.5 + Math.sin(runTime * 2 + i) * 0.3;
      monster.position.x += Math.sin(runTime + i) * 0.05;
    });

    // Update particles
    this.updateParticles(delta);
    
    // Game over condition
    if (this.monsterDistance <= 0) {
      this.gameOver.set(true);
      this.gameStarted.set(false);
      this.shakeIntensity = 3;
      
      // Force look back on game over
      this.camera.rotation.y = Math.PI;
      
      // Final render with shake
      this.camera.position.x += (Math.random() - 0.5) * this.shakeIntensity;
      this.camera.position.y += (Math.random() - 0.5) * this.shakeIntensity;
      this.renderer.render(this.scene, this.camera);
    }
  }
  
  private createDamageParticles(position: THREE.Vector3) {
    const count = 40;
    const geometry = new THREE.BufferGeometry();
    const positions = new Float32Array(count * 3);
    const velocities = new Float32Array(count * 3);
    
    for (let i = 0; i < count; i++) {
      positions[i * 3] = position.x;
      positions[i * 3 + 1] = position.y + 1;
      positions[i * 3 + 2] = position.z;
      
      velocities[i * 3] = (Math.random() - 0.5) * 15;
      velocities[i * 3 + 1] = (Math.random() - 0.5) * 15;
      velocities[i * 3 + 2] = (Math.random() - 0.5) * 15;
    }
    
    geometry.setAttribute('position', new THREE.BufferAttribute(positions, 3));
    
    const material = new THREE.PointsMaterial({
      color: 0xff0000,
      size: 0.4,
      transparent: true,
      opacity: 1,
      blending: THREE.AdditiveBlending
    });
    
    const points = new THREE.Points(geometry, material);
    points.userData['velocities'] = velocities;
    points.userData['life'] = 1.0;
    
    this.scene.add(points);
    this.particles.push(points);
  }

  private updateParticles(delta: number) {
    for (let i = this.particles.length - 1; i >= 0; i--) {
      const p = this.particles[i];
      const positions = p.geometry.attributes['position'].array as Float32Array;
      const velocities = p.userData['velocities'] as Float32Array;
      
      p.userData['life'] -= delta * 2;
      (p.material as THREE.PointsMaterial).opacity = p.userData['life'];
      
      for (let j = 0; j < positions.length / 3; j++) {
        positions[j * 3] += velocities[j * 3] * delta;
        positions[j * 3 + 1] += velocities[j * 3 + 1] * delta;
        positions[j * 3 + 2] += velocities[j * 3 + 2] * delta;
        
        // Add gravity to particles
        velocities[j * 3 + 1] -= 20 * delta;
      }
      
      p.geometry.attributes['position'].needsUpdate = true;
      
      if (p.userData['life'] <= 0) {
        this.scene.remove(p);
        this.particles.splice(i, 1);
      }
    }
  }

  private onWindowResize() {
    if (!isPlatformBrowser(this.platformId)) return;
    if (this.camera && this.renderer) {
      this.camera.aspect = window.innerWidth / window.innerHeight;
      this.camera.updateProjectionMatrix();
      this.renderer.setSize(window.innerWidth, window.innerHeight);
    }
  }
}
