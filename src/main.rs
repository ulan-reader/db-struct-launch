use tokio_postgres::{NoTls, Error};
use xmltree::Element;
use std::fs;
use std::path::Path;
use std::io;

#[tokio::main]
async fn main() -> Result<(), Error> {
    dotenvy::dotenv().ok();
    // Подключение к БД — здесь обязательно указать реальные параметры
    let connection_str = std::env::var("DATABASE").expect("DATABASE not set");
    println!("Подключаемся к БД...");
    let (client, connection) = match tokio_postgres::connect(&connection_str, NoTls).await {
        Ok(conn) => conn,
        Err(e) => {
            eprintln!("❌ Ошибка подключения к БД: {}", e);
            return Err(e);
        }
    };

    // Подключение в фоновом таске
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("❌ Ошибка соединения: {}", e);
        }
    });

    // Чтение XML
    println!("Читаем db/changeLog.xml...");
    let xml_content = match fs::read_to_string("db/changeLog.xml") {
        Ok(content) => content,
        Err(e) => {
            eprintln!("❌ Не удалось прочитать changeLog.xml: {}", e);
            return Ok(());
        }
    };

    let root = match Element::parse(xml_content.as_bytes()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("❌ Не удалось распарсить XML: {}", e);
            return Ok(());
        }
    };

    // Проходим по changeSet
    for change_set in root.children.iter().filter_map(|c| c.as_element()) {
        let id = change_set.attributes.get("id").cloned().unwrap_or_else(|| "unknown".to_string());
        let author = change_set.attributes.get("author").cloned().unwrap_or_else(|| "unknown".to_string());
        println!("🔹 Проверяем changeSet {} by {}", id, author);

        // Проверяем, был ли выполнен
        match client.query_opt(
            "SELECT id FROM databasechangelog WHERE id = $1 AND author = $2",
            &[&id, &author],
        ).await {
            Ok(Some(_)) => {
                println!("⏭ Пропускаем changeSet {} by {}", id, author);
                continue;
            },
            Ok(None) => println!("⚡ changeSet {} не найден, выполняем...", id),
            Err(e) => {
                eprintln!("❌ Ошибка запроса databasechangelog: {}", e);
                continue;
            }
        }

        // Выполняем SQL файлы
        for sql_file in change_set.children.iter().filter_map(|c| c.as_element()) {
            if sql_file.name == "sqlFile" {
                if let Some(path_attr) = sql_file.attributes.get("path") {
                    let sql_path = Path::new(path_attr.trim_start_matches("classpath:/"));
                    println!("📄 Выполняем файл {}", sql_path.display());

                    let sql_content = match fs::read_to_string(sql_path) {
                        Ok(c) => c,
                        Err(e) => {
                            eprintln!("❌ Не удалось прочитать {}: {}", sql_path.display(), e);
                            continue;
                        }
                    };

                    let split_statements = sql_file.attributes.get("splitStatements")
                        .map(|v| v == "true")
                        .unwrap_or(false);

                    if split_statements {
                        for stmt in sql_content.split(';') {
                            let stmt = stmt.trim();
                            if stmt.is_empty() { continue; }
                            if let Err(e) = client.batch_execute(stmt).await {
                                eprintln!("❌ Ошибка выполнения {}: {}", sql_path.display(), e);
                            } else {
                                println!("✅ Выполнен statement из {}", sql_path.display());
                            }
                        }
                    } else {
                        if let Err(e) = client.batch_execute(&sql_content).await {
                            eprintln!("❌ Ошибка выполнения {}: {}", sql_path.display(), e);
                        } else {
                            println!("✅ Выполнен {}", sql_path.display());
                        }
                    }

                    // Добавляем запись в databasechangelog
                    if let Err(e) = client.execute(
                        "INSERT INTO databasechangelog (id, author, filename, dateexecuted, orderexecuted, exectype) \
                         VALUES ($1, $2, $3, NOW(), 1, 'EXECUTED')",
                        &[&id, &author, &sql_path.to_string_lossy()],
                    ).await {
                        eprintln!("❌ Не удалось добавить запись в databasechangelog: {}", e);
                    } else {
                        println!("📝 Добавлена запись в databasechangelog");
                    }
                }
            }
        }
    }

    println!("Готово! Нажмите Enter, чтобы выйти...");
    let mut input = String::new();
    io::stdin().read_line(&mut input).unwrap();

    Ok(())
}
