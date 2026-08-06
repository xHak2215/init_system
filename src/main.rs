use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use serde::Deserialize;
use serde_json::from_str;
use std::thread;
use std::time::Duration;
use std::net::{TcpListener, TcpStream};
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use clearscreen;

#[derive(Debug, Deserialize)]
struct PathEntry {
    dir: String,
    venv_dir: String,
    run_file: String,
}

#[derive(Debug, Deserialize)]
struct Config {
    path: Vec<PathEntry>,
}

#[derive(Debug, Deserialize)]
struct Settings {process_list_server
    config: String,
    ip_port: String,
}

fn handle_client(mut stream: TcpStream, process_list_server: Arc<Mutex<Vec<Child>>>, conf_data: <Arc<Mutex<Vec<PathEntry>>>) {
    let mut data:String = String::new();
    match stream.read_to_string(&mut data) {
        Ok(_)=> {
            println!("command: {}", data);
        
            if data.starts_with("rest"){
                let arg: Vec<&str> = data.split(' ').collect();
                println!("{:?}", arg);

                if let Ok(idx) = arg[1].parse::<usize>(){
                    let mut guard = process_list_server.lock().unwrap();
                    if let Err(e) = guard[idx].kill() {
                        eprintln!("failed to kill old child: {}", e); // не рабочая фигня
                    }

//                    let mut venv: PathBuf = PathBuf::from(&conf_data.dir);
//                    venv.push(&conf_data.venv_dir);
//                    venv.push("bin/python3");

//                    conf_data[idx]
//                    if let Ok(child) = Command::new(&venv)
//                    .arg(&file)
//                    .stdout(log.try_clone()?)
//                    .stderr(log)
//                    .spawn()
//                    .map_err(|e| format!("Failed to spawn {}: {}", venv.display(), e))
//                        println!("subprocess restrrt");
                }
            }
        },
        Err(_)=>eprintln!("error read server stream")
    }
    // делаем snapshot pid-ов под lock и отправляем клиенту
    let pids: Vec<u32> = {
        let guard = process_list_server.lock().unwrap();
        guard.iter().map(|c| c.id()).collect()
    };
    let resp: String = format!("pids: {:?}\n", pids);
    let _ = stream.write_all(resp.as_bytes());
}


fn server(ip: String, process_list_server: Arc<Mutex<Vec<Child>>>, conf_data: Arc<Mutex<Vec<PathEntry>>>) {
    let listener = TcpListener::bind(&ip).expect("bind failed");
    println!("Server listening on {}", ip);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let tlist = Arc::clone(&process_list_server);
                //let tconf_data = Arc::clone(&conf_data);
                thread::spawn(move || {
                    handle_client(stream, tlist, conf_data);
                });
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cwd: PathBuf = env::current_dir()?; // рабочая директория
    let mut settings_file = PathBuf::from(cwd.clone());
    settings_file.push("settings.json");

    let sf:String = fs::read_to_string(settings_file)
        .map_err(|_| "Can't read settings file")?;
    let sett: Settings = from_str(&sf).map_err(|e| format!("Can't settings parse JSON: {}", e))?;

    let config_path: &Path = Path::new(&sett.config);
    let s: String = fs::read_to_string(config_path)
        .map_err(|e| format!("Can't read file {}: {}", config_path.display(), e))?;

    let cfg: Config = from_str(&s).map_err(|e| format!("Can't parse JSON: {}", e))?;

    // Храним Vec<Child> в Arc<Mutex<...>>
    let process_list: Arc<Mutex<Vec<Child>>> = Arc::new(Mutex::new(Vec::new()));
    let mut info_buffer: String = String::new();

    println!("start running:\n");
    for entry in cfg.path {
        let mut venv: PathBuf = PathBuf::from(&entry.dir);
        venv.push(&entry.venv_dir);
        venv.push("bin/python3");

        let mut file: PathBuf = PathBuf::from(&entry.dir);
        file.push(&entry.run_file);

        let name: &str = Path::new(&entry.dir)
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| format!("Can't determine directory name for {}", entry.dir))?;

        let mut log_file = cwd.clone();
        log_file.push("std");

        let p: &Path = Path::new(&log_file);
        if !p.exists() {
            fs::create_dir_all(p)?; // create_dir_all создаст все отсутствующие родительские каталоги
        }

        log_file.push(format!("{}.log", name));

        let log: File = File::create(&log_file)
            .map_err(|e: std::io::Error| format!("не удалось открыть лог файл {}: {}", log_file.display(), e))?;

        info_buffer += &format!("dir: {}, venv_dir: {}, file: {}, log: {}\n",
            entry.dir, entry.venv_dir, entry.run_file, log_file.display());

        let path: &Path = Path::new(&entry.dir);
        match fs::read_dir(path) {
            Ok(_) => env::set_current_dir(path)?,
            Err(_) => eprint!("error not found dir {}", path.display()),
        }

        let child: Child = Command::new(&venv)
            .arg(&file)
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()
            .map_err(|e| format!("Failed to spawn {}: {}", venv.display(), e))?;

        // Помещаем Child в общий вектор под lock'ом
        {
            let mut guard = process_list.lock().unwrap();
            guard.push(child);
        }
    }

    // Запускаем сервер, передаём клон Arc
    let process_list_server = Arc::clone(&process_list);
    let conf = Arc::new(cfg.path);
    thread::spawn(move || {
        server(sett.ip_port, process_list_server, conf);
    });

    let mut status: String;
    let mut status_buffer: String;
    let mut old_data: String = String::new();

    loop {
        status_buffer = String::new();
        // Берём lock на список, проходим по нему и проверяем статус каждого child через try_wait()
        {
            let mut guard = process_list.lock().unwrap();
            // Итерируем по индексам, чтобы при необходимости можно было удалять завершённые процессы
            let mut i: usize = 0usize;
            while i < guard.len() {
                let child: &mut Child = &mut guard[i];
                match child.try_wait() {
                    Ok(Some(code)) => status = format!("exited ({})", code),
                    Ok(None) => status = "working".to_string(),
                    Err(err) => status = format!("error: {}", err),
                }
                status_buffer += &format!("pid {} , status: {}\n", child.id(), status);
                i += 1;
            }
            // В этом варианте не удаляем завершённые процессы автоматически.
            // Если хотите удалять, используйте retain: guard.retain(|c| c.try_wait().ok().map_or(true, |s| s.is_none()));
        }


        if status_buffer != old_data {
            clearscreen::clear().expect("failed to clear screen");
            println!("{}\n{}", info_buffer, status_buffer);
        }
        old_data = status_buffer.clone();

        thread::sleep(Duration::from_millis(30));
    }
}

